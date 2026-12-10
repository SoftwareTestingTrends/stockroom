# Stockroom

Course demo app for *System Design Explained*. See README.md.

- `make test`, `make lint` and `make test-integration` (with `make up`) must pass before any commit.
- The "Known weaknesses" in README.md are deliberate teaching material. Don't fix them in the code; each one has a setting that switches it off. Defaults must keep reproducing the bugs.
- Keep the code readable for testers who know a little Python: plain functions, comments that say why.
- The store is Canadian: prices in Canadian dollars (cents in code), Canadian English in shop text (colour, centre), customers across the provinces. All data is fictional and uses example.com addresses.
- `course/<lesson-slug>/` holds each lesson's exercise files and recorded runs.
