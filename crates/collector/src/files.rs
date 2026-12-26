//! Files that a source puts into a folder: recent ones are kept in a cache, and a file that cannot
//! be downloaded does not stop the whole network.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use reqwest::Url;

use crate::ProviderError;

/// After this many failures in a row we do without the file: all requests for an hour and a half
/// around it need it, and waiting for it would mean stopping the network.
const FILE_ATTEMPTS: u32 = 3;
/// If more files per request cannot be downloaded, the problem is not in them but in the source.
const MAX_BAD_FILES: usize = 2;

#[derive(Debug)]
struct Cached<T> {
    file: T,
    fetched_at: DateTime<Utc>,
    /// Number of the last request that needed the file.
    used: u64,
}

/// Counters of one request, for the logs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Downloads {
    pub downloaded: usize,
    pub skipped: usize,
}

/// Recent files: a published file does not change, and neighbouring requests need the same ones.
///
/// A request: [`accept`](Self::accept) for each file that is not in the cache, then
/// [`finish`](Self::finish), reading ([`get`](Self::get)) and [`evict`](Self::evict).
#[derive(Debug)]
pub(crate) struct FileCache<T> {
    provider: &'static str,
    capacity: usize,
    files: HashMap<Url, Cached<T>>,
    /// How many times in a row the file could not be downloaded.
    failures: HashMap<Url, u32>,
    request: u64,
    current: Downloads,
    /// The error of a file that is still worth another try.
    retry: Option<ProviderError>,
    /// How many files a request can do without.
    max_bad: usize,
}

/// The address without `#…`: sources that rewrite files under the same name keep the issue number
/// there. Failures are counted per file and not per issue.
fn address(url: &Url) -> Url {
    let mut url = url.clone();
    url.set_fragment(None);
    url
}

/// An empty listing is an error: the listing has changed its form, and otherwise we would silently
/// be left without data.
pub(crate) fn check_listing<E>(entries: &[E], folder: &Url) -> Result<(), ProviderError> {
    if entries.is_empty() {
        return Err(ProviderError::Format(format!("no data files in {folder}")));
    }
    Ok(())
}

impl<T> FileCache<T> {
    pub fn new(provider: &'static str, capacity: usize) -> Self {
        Self {
            provider,
            capacity,
            files: HashMap::new(),
            failures: HashMap::new(),
            request: 0,
            current: Downloads::default(),
            retry: None,
            max_bad: MAX_BAD_FILES,
        }
    }

    /// Starts a request: the counters of the previous one, even an interrupted one, do not count.
    pub fn begin(&mut self) {
        self.current = Downloads::default();
        self.retry = None;
    }

    /// The same for a source where a file is one station and not the whole network: a request can
    /// do without a twentieth of the files.
    pub fn begin_many(&mut self, files: usize) {
        self.begin();
        self.max_bad = MAX_BAD_FILES.max(files / 20);
    }

    pub fn contains(&self, url: &Url) -> bool {
        self.files.contains_key(url)
    }

    /// The file and when it was downloaded.
    pub fn get(&self, url: &Url) -> Option<(&T, DateTime<Utc>)> {
        self.files.get(url).map(|c| (&c.file, c.fetched_at))
    }

    /// A downloaded file goes to the cache; a failure is an error at once if the problem is not in
    /// the file but in the source. A file that fails [`FILE_ATTEMPTS`] times in a row is skipped if
    /// the others are available. The next requests try it again.
    pub fn accept(
        &mut self,
        url: &Url,
        file: Result<T, ProviderError>,
    ) -> Result<(), ProviderError> {
        match file {
            Ok(file) => {
                self.failures.remove(&address(url));
                self.current.downloaded += 1;
                let cached = Cached {
                    file,
                    fetched_at: Utc::now(),
                    used: self.request,
                };
                self.files.insert(url.clone(), cached);
                Ok(())
            }
            Err(
                error @ (ProviderError::Status { .. }
                | ProviderError::Decode(_)
                | ProviderError::Format(_)),
            ) => {
                let failures = self.failures.entry(address(url)).or_default();
                *failures += 1;
                self.current.skipped += 1;
                if self.current.skipped > self.max_bad {
                    return Err(error);
                }
                if *failures < FILE_ATTEMPTS {
                    self.retry = Some(error);
                } else {
                    tracing::warn!(provider = self.provider, %url, %error, "file skipped");
                }
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// Result of the download: an error if some file is still worth another try. What has been
    /// downloaded stays in the cache.
    pub fn finish(&mut self) -> Result<Downloads, ProviderError> {
        if let Some(error) = self.retry.take() {
            return Err(error);
        }
        // Files that dropped out of all requests without ever being downloaded.
        if self.failures.len() > self.capacity {
            self.failures.clear();
        }
        Ok(self.current)
    }

    /// Marks the files of this request and forgets those not needed for long; the current ones stay
    /// even if there are more of them than the capacity.
    pub fn evict<'a>(&mut self, used: impl Iterator<Item = &'a Url>) {
        self.request += 1;
        for url in used {
            if let Some(cached) = self.files.get_mut(url) {
                cached.used = self.request;
            }
        }
        while self.files.len() > self.capacity {
            let unused = self.files.iter().filter(|(_, c)| c.used < self.request);
            let oldest = unused.min_by_key(|(_, cached)| cached.used);
            let Some(url) = oldest.map(|(url, _)| url.clone()) else {
                break;
            };
            self.files.remove(&url);
        }
    }
}
