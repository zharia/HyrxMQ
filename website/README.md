# Hyrx GitHub Pages site

This directory is the Jekyll source for the Hyrx/HyrxMQ GitHub Pages site.

## Build locally

    cd website
    bundle install
    bundle exec jekyll serve --baseurl ""

The GitHub Actions workflow at `.github/workflows/pages.yml` uses the official GitHub Pages Jekyll build action and deploys the generated artifact.

The site is a curated introduction and navigation layer. The repository's `docs/`, source, tests and benchmark reports remain canonical. Keep claims aligned with evidence; distinguish implementation from design intent and historical measurements.
