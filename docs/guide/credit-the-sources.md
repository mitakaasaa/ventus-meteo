# Credit the data sources

The measurements belong to weather services. Almost all of them require you to name them wherever
their data is shown. You will find out which text to show.

## Steps

1. Note the `source` of every value you show. It is in all REST answers with measurements and next to
   every value in MQTT.

2. Get the terms of all sources that the service uses:

   ```bash
   curl -s localhost:8080/v1/sources
   ```

3. Find the entry with the same `source` and take its `attribution`:

   ```json
   {"provider": "Environment and Climate Change Canada",
    "url": "https://eccc-msc.github.io/open-data/",
    "license": "Data Server End-use Licence",
    "license_url": "https://github.com/ECCC-MSC/open-data/blob/master/docs/licence/readme_en.md",
    "notice": "Data Source: Environment and Climate Change Canada. Contains information licenced under the Data Server End-use Licence of Environment and Climate Change Canada.",
    "changes": "Units converted to SI."}
   ```

4. Show `notice` next to the data, with a link to `license_url` if there is one. Many licences also
   require you to say what was changed: that text is in `changes`. If you change the data yourself, say
   so too.

## Before commercial use

Read the licence of every source you use: the service does not check what you do with the data. Pay
attention to these:

- `buienradar` and `ipma` allow only non-commercial use;
- `cy-dom` and `chmi` do not state a licence, and `hungaromet` requires consent for changes;
- `lhmt` (Lithuania) is under CC BY-SA 4.0: what you make from its data has to be shared under the
  same terms.

All of these except `lhmt` are switched off unless the administrator has switched them on. The full
list is in [Data sources](../reference/sources.md).

This page is not legal advice.
