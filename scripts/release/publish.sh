#!/usr/bin/env bash
# Publishes the version in build.sbt as a GitHub release:
#   1. checks that everything is ready, before changing anything
#   2. runs the tests, then package.sh (the jar and the zip, in target/release)
#   3. tags the current commit v<version> and pushes the tag to origin
#   4. creates the GitHub release "data-highway-<version>" with scripts/release/notes/<version>.md as its
#      description, and uploads the jar and the zip
#
# Usage: scripts/release/publish.sh [--dry-run] [--skip-tests] [--yes]
#   --dry-run     run the checks and show what would be done, without building or publishing anything
#   --skip-tests  don't run `sbt test` first
#   --yes         don't ask for confirmation before pushing the tag and creating the release
#
# Needs: git, sbt, zip, and the GitHub CLI `gh`, logged in (`gh auth login`).
# Run it on master, after merging the release branch, with master pushed.
set -euo pipefail
cd "$(dirname "$0")/../.."

dry_run=false
skip_tests=false
assume_yes=false
for arg in "$@"; do
  case "$arg" in
    --dry-run) dry_run=true ;;
    --skip-tests) skip_tests=true ;;
    --yes) assume_yes=true ;;
    -h | --help) sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Unknown option: $arg (see --help)" >&2; exit 2 ;;
  esac
done

problems=()
problem() { problems+=("$1"); }
step() { printf '\n==> %s\n' "$1"; }

version=$(sed -n 's/^version := "\([^"]*\)".*/\1/p' build.sbt)
[ -n "$version" ] || { echo "No version found in build.sbt" >&2; exit 1; }
tag="v$version"
name="data-highway-$version"
notes="scripts/release/notes/$version.md"
release_branch=master

echo "Publishing $name (tag $tag)"

# Checks ------------------------------------------------------------------------------------------------------------

step "Checking"

for tool in git sbt zip gh; do
  command -v "$tool" > /dev/null || problem "'$tool' is not installed."
done
if command -v gh > /dev/null && ! gh auth status > /dev/null 2>&1; then
  problem "gh is not logged in: run 'gh auth login'."
fi

branch=$(git rev-parse --abbrev-ref HEAD)
[ "$branch" = "$release_branch" ] || problem "On branch '$branch': release from '$release_branch' (merge the release branch first)."

# Tracked files only: an untracked file can't change what the tag points to.
[ -z "$(git status --porcelain --untracked-files=no)" ] || problem "There are uncommitted changes: commit or stash them."

git fetch --quiet origin "$release_branch" || problem "Could not fetch from origin."
if [ "$(git rev-parse HEAD)" != "$(git rev-parse "origin/$release_branch" 2> /dev/null)" ]; then
  problem "HEAD is not the same commit as origin/$release_branch: push or pull first."
fi

git rev-parse -q --verify "refs/tags/$tag" > /dev/null && problem "Tag $tag already exists locally."
[ -z "$(git ls-remote --tags origin "refs/tags/$tag")" ] || problem "Tag $tag already exists on origin."
if command -v gh > /dev/null && gh release view "$tag" > /dev/null 2>&1; then
  problem "A GitHub release for $tag already exists."
fi

[ -s "$notes" ] || problem "No release notes: write $notes (it becomes the release description)."

# The Docker files name the version too: a release with stale ones ships images of another version.
grep -q "^ARG DATA_HIGHWAY_VERSION=$version\$" docker/rest/generic/Dockerfile ||
  problem "docker/rest/generic/Dockerfile: ARG DATA_HIGHWAY_VERSION is not $version."
grep -q "^ARG DATA_HIGHWAY_VERSION=$version\$" docker/rest/specific/Dockerfile ||
  problem "docker/rest/specific/Dockerfile: ARG DATA_HIGHWAY_VERSION is not $version."
for file in docker/rest/generic/docker-compose.yml docker/rest/specific/docker-compose.yml docker/rest/specific/app-deployment.yaml; do
  grep -q "data-highway-app:$tag\$" "$file" || problem "$file: the image is not data-highway-app:$tag."
done

if [ ${#problems[@]} -gt 0 ]; then
  echo "Not ready to publish:" >&2
  printf '  - %s\n' "${problems[@]}" >&2
  exit 1
fi
echo "Ready: $(git log -1 --format='%h %s')"

if $dry_run; then
  step "Dry run: would now"
  $skip_tests || echo "  - run: sbt -batch test"
  echo "  - run: scripts/release/package.sh"
  echo "  - tag $(git rev-parse --short HEAD) as $tag and push the tag to origin"
  echo "  - create the GitHub release '$name' from $notes, with $name.jar and $name.zip"
  exit 0
fi

# Build -------------------------------------------------------------------------------------------------------------

if ! $skip_tests; then
  step "Running the tests"
  sbt -batch test
fi

step "Building the release files"
scripts/release/package.sh
jar="target/release/$name.jar"
zip="target/release/$name.zip"
[ -f "$jar" ] && [ -f "$zip" ] || { echo "package.sh did not produce $jar and $zip" >&2; exit 1; }

# Publish -----------------------------------------------------------------------------------------------------------

if ! $assume_yes; then
  printf '\nPush tag %s (%s) to origin and publish the GitHub release %s? [y/N] ' \
    "$tag" "$(git rev-parse --short HEAD)" "$name"
  read -r answer
  case "$answer" in
    y | Y | yes) ;;
    *) echo "Stopped: nothing was published (the files are in target/release)."; exit 1 ;;
  esac
fi

step "Tagging $tag"
git tag -a "$tag" -m "$name"
git push origin "refs/tags/$tag"

step "Creating the GitHub release"
if ! gh release create "$tag" "$jar" "$zip" --verify-tag --title "$name" --notes-file "$notes"; then
  echo >&2
  echo "The tag $tag is pushed, but the release was not created. Fix the problem, then either:" >&2
  echo "  gh release create $tag $jar $zip --verify-tag --title $name --notes-file $notes" >&2
  echo "or remove the tag and run this script again:" >&2
  echo "  git push --delete origin $tag && git tag -d $tag" >&2
  exit 1
fi

echo
echo "Published: $(gh release view "$tag" --json url --jq .url)"
