# Hyrx GitHub Pages site

This directory is the Jekyll source for the Hyrx/HyrxMQ GitHub Pages site.

## Build locally

    cd website
    bundle install
    bundle exec jekyll serve --baseurl ""

The GitHub Actions workflow at `.github/workflows/pages.yml` uses the official GitHub Pages Jekyll build action and deploys the generated artifact.

The site is a curated introduction and navigation layer. The repository's `docs/`, source, tests and benchmark reports remain canonical. Keep claims aligned with evidence; distinguish implementation from design intent and historical measurements.

## Design system

- `_layouts/page.html` is the shared semantic shell for all documentation pages.
- `assets/css/site.css` owns the responsive visual system, typography, navigation, tables, code blocks and landing-page components.
- The header uses the official Hyrx dark logo asset supplied by the project: `https://hyrxmq.bytemoney.co.za/assets/logo-on-dark-BRzsv16M.png`.
- Keep page content semantic and lightweight. Prefer Markdown headings, lists, tables and fenced code blocks; use the documented `.callout`, `.grid-links` and `.architecture-strip` components only where they improve comprehension.
- Verify the desktop and narrow-screen layouts after changing shared styles. Tables and long code lines must remain horizontally navigable without widening the page.
