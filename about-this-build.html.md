# About this build

This documentation was built on **2026-12-23 15:09 UTC** from commit b1eb3ca on branch master, for **dynamodol 0.1.16** (from pyproject.toml).

#### WARNING
The documentation and the package may be misaligned:

- The documented version (0.1.16) is behind the latest release on PyPI (0.1.17): `pip install dynamodol` gives newer code than these docs describe.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | b1eb3cab9152e20f157d366f354ecb34ca36bb3f |
| Branch              | master                                   |
| Tags at this commit | none                                     |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/dynamodol      |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/dynamodol                                                              |
| Run          | 51364172938                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | b1eb3cab9152e20f157d366f354ecb34ca36bb3f (in the history of the built commit) |

## Tools

|          |         |
|----------|---------|
| epythet  | 0.2.26  |
| Sphinx   | 9.1.1   |
| docutils | 0.22.4  |
| Python   | 3.12.16 |

## Configuration as resolved

|               |                             |
|---------------|-----------------------------|
| theme         | auto (Sphinx theme shibuya) |
| accent        | #4e6200                     |
| api_generator | autosummary                 |
| ignore        | tests/, scrap/, examples/   |
| agent_outputs | true                        |
| aggregates    | md                          |
| ai_artifacts  | true                        |

## Package on PyPI

Latest release: 0.1.17, newer than the documented version (0.1.16).

## Reproduce

```bash
git clone https://github.com/i2mint/dynamodol && cd dynamodol
git checkout b1eb3cab9152e20f157d366f354ecb34ca36bb3f
pip install "epythet==0.2.26"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).
