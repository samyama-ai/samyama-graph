# Disease Surveillance KG (WHO GHO) — Case Study

WHO Global Health Observatory outbreak reports and immunization coverage, country
by country. The graph answers public-health questions — disease burden, immunity
gaps, regional structure — and joins cleanly to the health-systems and
health-determinants graphs via ISO country code.

![Surveillance demo](demo.gif)

```bash
cd case_studies/surveillance && ./run.sh        # validate every query
RECORD=1 ./run.sh                               # also regenerate demo.gif
```

## The graph

**Scale:** 216,553 nodes · 241,084 edges (from a 6 MB snapshot)

| Node label | Count | Key properties |
|------------|-------|----------------|
| HealthIndicator | 163,950 | name, value, year, indicator_code |
| DiseaseReport | 42,136 | year, value |
| VaccineCoverage | 10,212 | antigen, coverage_pct, year |
| Country | 234 | name, iso_code |
| Disease | 15 | name, indicator_code |
| Region | 6 | name, who_code |

**Relationships:** `HAS_INDICATOR` (149K), `REPORT_OF` (42K), `REPORTED` (40K),
`HAS_COVERAGE` (9.7K), `IN_REGION`.

## Showcase queries

See [`queries.cypher`](queries.cypher): which diseases are under surveillance →
highest reported burden (summed case counts) → most-reporting countries → lowest
average immunization coverage (the immunity gaps) → WHO regional structure. Every
query returns real rows (DoD-gated).

The `Country.iso_code` property is the **federation key**: the same node identity
lets you join this graph to health-systems (workforce, preparedness) and
health-determinants (pollution, water) — cross-domain public-health analysis
without a single hand-written join key.

## Question catalog

[`surveillance.sgqueries`](./surveillance.sgqueries) holds 34 questions (easy to hard, three unanswerable), built with `catalog-build --release` against the pinned snapshot
(#1154). [`questions.json`](questions.json) is its source. Every entry is checked
weekly against the published snapshot by
[`kg-catalogs.yml`](../../.github/workflows/kg-catalogs.yml).

```bash
samyama queries list case_studies/surveillance/surveillance.sgqueries
samyama queries run  case_studies/surveillance/surveillance.sgqueries --snapshot surveillance.sgsnap \
    --entry <id> [--param name=value]...
samyama verify surveillance.sgsnap --queries case_studies/surveillance/surveillance.sgqueries
```

A template runs with bound values only, held to its declared types and enums
and to ten times the work its sample did (#1156).

**Data caveats the catalog surfaces** (#1609). Four of the fifteen disease
indicators (both malaria series, leprosy, yaws) have no reports
(`sv_silent_diseases`); 64 countries have no WHO region (`sv_unregioned`);
2,323 reports name no country (`sv_unattributed_reports`). Health indicators
carry several values per country and year with no breakdown recorded, so the
catalog asks for ranges and extremes rather than a single value.

**Fixed in the loader, not yet in the published snapshot.** Two of these
caveats came from `crates/samyama-examples/examples/common/surveillance_common.rs`, not from WHO:

- **The 64 countries without a region.** They had none because
  `country_regions.json` left them out, although the GHO country list gives
  each one's region as `ParentCode`. The loader now falls back to it. A rebuild
  leaves 6 countries without a region, and WHO gives none for those (Hong Kong,
  Macao, Kosovo, Pristina, the Channel Islands, the former Serbia and
  Montenegro).
- **The unattributed reports.** All 2,323 are WHO-region, world and
  income-group aggregates, not country reports. The same is true of 550
  `VaccineCoverage` and 14,647 `HealthIndicator` rows. Every report, coverage
  and indicator row now carries:
  - `scope`: `country`, `who_region`, `global`, `income_group` or
    `other_aggregate`;
  - `area_code`;
  - for a WHO region, a link from its `Region`.

  Filter on `scope = 'country'` to average over countries only.
- **The repeated health indicators.** They are GHO's breakdowns: India's 2021
  life expectancy is one value each for both sexes, male and female. Each
  row now carries `breakdown` (`SEX=SEX_MLE`), and its id ends in the
  breakdown, so the three are told apart.
- **The cholera labels are not swapped.** GHO's own names are right
  (`CHOLERA_0000000001` = cases). But 2,253 of the 2,469 case records give
  the number only as text (`Value`), with `NumericValue` empty, and the loader
  read `NumericValue` alone. It now falls back to a `Value` that is a plain
  number. Run on GHO's data, cases span 1949–2016 with 2,469 reports, not
  2011–2016 with 216.

The four silent diseases are not a loader defect: GHO returns no records for
`MALARIA001` or `MALARIA002`, and no answer for `NTD_LEPROSY0001` or
`NTD_YAWS1`.

The asset above predates the fix. `sv_unregioned` and
`sv_unattributed_reports` keep their current answers until it is rebuilt and
re-published.

## Data & license

Source: [WHO Global Health Observatory](https://www.who.int/data/gho). Snapshot
`surveillance.sgsnap` on release
[`kg-snapshots-v4`](https://github.com/samyama-ai/samyama-graph/releases/tag/kg-snapshots-v4)
(sha256 pinned in [`case.env`](case.env)). Built by the
[`surveillance-kg`](https://github.com/samyama-ai/surveillance-kg) loader.
