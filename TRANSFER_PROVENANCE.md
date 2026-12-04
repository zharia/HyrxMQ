# Repository Transfer Provenance

## Transfer result

The Hyrx/HyrxMQ source tree has been extracted from the Semantic-Computational-Runtime repository into this repository using Git subtree history rewriting.

- **Source repository:** https://github.com/zharia/Semantic-Computational-Runtime
- **Source branch:** `master`
- **Source commit:** `5fd75b6aaffe5d7a2c673cc2c94145358fc5563f`
- **Source commit tree:** `e829ed270451627f0e3d8ccf15132c11c7f0484d`
- **Source subtree:** `runtime/HyrxMQ`
- **Source subtree tree:** `49cc46ac69f30ff5ee3fc15ed97b03870b5d81e8`
- **Extracted history head:** `5666a4240cbe1a2c15c5c1ed447cc188e3fda13c`
- **Extracted tree:** `49cc46ac69f30ff5ee3fc15ed97b03870b5d81e8`
- **Destination repository:** https://github.com/zharia/HyrxMQ

## Method

The source was checked out with complete Git history and extracted using:

```sh
git subtree split --prefix=runtime/HyrxMQ
```

The resulting extracted commit retains the history of changes to the subtree. Commit IDs differ from the original SCR commits because subtree extraction rewrites commit trees and parent relationships. The extracted head's tree SHA is identical to the source subtree tree SHA recorded above.

## Workflow-file handling

The initial authenticated push was performed by a GitHub Actions workflow. To avoid the workflow-token restriction on pushing workflow-file changes, the two source workflow files were restored after the history push through the GitHub Contents API:

- `.github/workflows/ci.yml`
- `.github/workflows/phase0.yml`

Their content was fetched from the source commit and restored unchanged. The extraction workflow itself was temporary and is not part of the final project tree.

## Submodule handling

The original SCR-level `.gitmodules` entry used the path `runtime/HyrxMQ/vendor/flare`. This repository has its own `.gitmodules` with the path corrected to `vendor/flare`, preserving the pinned submodule commit:

`07dbfcb06fda9cd3f427ef8fc568b75c53fba152`

The submodule URL is normalised to HTTPS.

## Preservation and limitations

- The source repository was not modified by the extraction.
- The complete tracked subtree contents are represented in the destination, including the Flare gitlink and executable file modes.
- The extracted subtree commit history is retained.
- Source repository tags were not automatically migrated. Any release tags intended to exist in this repository must be reviewed and recreated against the corresponding extracted commits.
- The transfer is a repository extraction, not a claim that the project has passed a fresh build, test, security or production qualification.

## Verification

The destination tree was recursively inspected after transfer. Its tree SHA at the extracted history head matched the source subtree tree SHA exactly. The two workflow files were then restored, and the destination tree was checked again.

The original source remains available at the source repository URL above as the historical record and rollback reference.
