# Releasing the MATLAB SDK

No package registry: a release is a git tag plus a GitHub Release with a zip.
Run from the repo root, on an up-to-date `main`. Example uses `0.3.2`.

1. **Bump the version** (both, in one commit)
   - `matlab/DB.m`: `VERSION = "0.3.2"` (sent to the server as `sdk/matlab:<version>`)
   - `matlab/CHANGELOG.md`: move `[Unreleased]` items under `## [0.3.2] - YYYY-MM-DD`
     and add the footer link
     `[0.3.2]: https://github.com/marpledata/marple-sdk/releases/tag/matlab-v0.3.2`
   - `git commit -am "MATLAB 0.3.2" && git push origin main`
2. **Tag** (after the bump commit is on `main`)
   - `git tag -a matlab-v0.3.2 -m "MATLAB SDK 0.3.2"`
   - `git push origin matlab-v0.3.2`
   - Wait for the GitLab → GitHub mirror to show it at
     https://github.com/marpledata/marple-sdk/tags
3. **Zip** (needs the tag from step 2; writes outside the repo)
   - `git archive --format=zip --prefix=marple-matlab-0.3.2/ -o ../marple-matlab-0.3.2.zip matlab-v0.3.2:matlab`
   - Check `config.json` in the zip holds no real token.
4. **GitHub Release** — https://github.com/marpledata/marple-sdk/releases/new
   - Tag: `matlab-v0.3.2` (existing); title: `MATLAB SDK v0.3.2`
   - Notes: the 0.3.2 section of `CHANGELOG.md`
   - Attach the zip; untick "Set as latest release" so `mdb-cli-v*` stays latest
   - With `gh`: `gh release create matlab-v0.3.2 ../marple-matlab-0.3.2.zip -R marpledata/marple-sdk -t "MATLAB SDK 0.3.2" --notes-file notes.md --latest=false`

If `parquet-transcode` binaries change, release that crate separately
(`rust/RELEASING.md`) and bump `DB.TRANSCODE_VERSION`.
