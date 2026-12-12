set shell := ["bash", "-c"]
publish_order := "tracen_ir tracen_analytics tracen_catalog tracen_dsl tracen_eval tracen_export tracen_pack_codegen tracen_engine tracen_pack tracen_ffi_core tracen_ffi tracen"

# Default target prints available recipes.
default:
	@just --list

fmt:
	cargo fmt --all

fmt-check:
	cargo fmt --all --check

clippy:
	cargo clippy --locked --workspace --all-targets -- -D warnings

test:
	cargo test --locked --workspace

snapshot-check:
	cargo test --locked -p tracen_dsl --test characterization
	cargo test --locked -p tracen_engine --test characterization
	cargo test --locked -p tracen_pack_codegen --test characterization

snapshot-update:
	TRACEN_UPDATE_SNAPSHOTS=1 cargo test --locked -p tracen_dsl --test characterization
	TRACEN_UPDATE_SNAPSHOTS=1 cargo test --locked -p tracen_engine --test characterization
	TRACEN_UPDATE_SNAPSHOTS=1 cargo test --locked -p tracen_pack_codegen --test characterization

doc:
	RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps

check: fmt-check clippy snapshot-check test doc

audit:
	cargo audit
	cargo audit --no-fetch --file crates/tracen_pack/tests/fixtures/generated-packs/Cargo.lock

publish-check:
	cargo check --workspace --locked

bump arg1="up" arg2="patch":
	@set -euo pipefail; \
	mode="{{arg1}}"; \
	level="{{arg2}}"; \
	if [ "$mode" != "up" ] && [ "$mode" != "down" ]; then \
		level="$mode"; \
		mode="up"; \
	fi; \
	case "$mode" in up|down) ;; *) echo "mode must be 'up' or 'down'"; exit 2;; esac; \
	case "$level" in patch|minor|major) ;; *) echo "level must be 'patch', 'minor', or 'major'"; exit 2;; esac; \
	fixture_manifest="crates/tracen_pack/tests/fixtures/generated-packs/Cargo.toml"; \
	version_files=(Cargo.toml Cargo.lock "${fixture_manifest%.toml}.lock"); \
	if ! git diff --quiet -- "${version_files[@]}" || ! git diff --cached --quiet -- "${version_files[@]}"; then \
		echo "commit or stash existing changes to the version manifest and lockfiles before bumping"; \
		exit 2; \
	fi; \
	old="$(awk '/^\[workspace.package\]$/ { in_section = 1; next } /^\[/ { in_section = 0 } in_section && /^version = / { gsub(/"/, "", $3); print $3; exit }' Cargo.toml)"; \
	if [ -z "$old" ]; then echo "Cargo.toml is missing [workspace.package] version"; exit 2; fi; \
	IFS=. read -r major minor patch <<< "$old"; \
	case "$major.$minor.$patch" in *[!0-9.]*|*.*.*.*) echo "unsupported semver version: $old"; exit 2;; esac; \
	if [ "$mode" = "up" ]; then \
		case "$level" in \
			major) major=$((major + 1)); minor=0; patch=0;; \
			minor) minor=$((minor + 1)); patch=0;; \
			patch) patch=$((patch + 1));; \
		esac; \
	else \
		case "$level" in \
			major) major=$((major - 1));; \
			minor) minor=$((minor - 1));; \
			patch) patch=$((patch - 1));; \
		esac; \
	fi; \
	if [ "$major" -lt 0 ] || [ "$minor" -lt 0 ] || [ "$patch" -lt 0 ]; then \
		echo "cannot bump $level $mode from $old"; \
		exit 2; \
	fi; \
	new="$major.$minor.$patch"; \
	packages="{{publish_order}}"; \
	tmp="$(mktemp)"; \
	awk -v old="$old" -v new="$new" -v packages="$packages" '\
		BEGIN { split(packages, names, " "); for (i in names) package[names[i]] = 1 } \
		/^\[workspace.package\]$/ { in_workspace_package = 1; print; next } \
		/^\[/ && $0 != "[workspace.package]" { in_workspace_package = 0 } \
		in_workspace_package && $0 == "version = \"" old "\"" { print "version = \"" new "\""; next } \
		{ \
			line = $0; \
			for (name in package) { \
				prefix = name " = { version = \"" old "\""; \
				if (index(line, prefix) == 1) { sub("version = \"" old "\"", "version = \"" new "\"", line); break } \
			} \
			print line; \
		}' Cargo.toml > "$tmp"; \
	mv "$tmp" Cargo.toml; \
	cargo check --workspace --offline >/dev/null; \
	cargo update --workspace --offline --manifest-path "$fixture_manifest"; \
	git commit --only -m "chore: bump $mode $level version" -- "${version_files[@]}" >/dev/null; \
	echo "tracen workspace version: $old -> $new"

release-tag:
	bash scripts/release-tag-if-needed.sh

release-changelog tag:
	@bash scripts/release-changelog.sh "{{tag}}"

release-changelog-push tag branch="main":
	@bash scripts/release-changelog.sh "{{tag}}" --push --branch "{{branch}}"

workflow-release-tag:
	bash scripts/workflow-release-tag.sh

workflow-changelog-on-tag:
	bash scripts/workflow-changelog-on-tag.sh

workflow-ts-check:
	bash scripts/workflow-ts-check.sh

workflow-scripts-check:
	bash -n scripts/*.sh
	just --list >/dev/null

workflow-ci-result changes rust scripts ts audit:
	bash scripts/workflow-ci-result.sh "{{changes}}" "{{rust}}" "{{scripts}}" "{{ts}}" "{{audit}}"

publish-dry-run:
	@for pkg in {{publish_order}}; do \
		echo "==> dry-run $pkg"; \
		cargo publish -p "$pkg" --dry-run --no-verify; \
	done

publish-all:
	@for pkg in {{publish_order}}; do \
		echo "==> publish $pkg"; \
		attempt=1; \
		until cargo publish -p "$pkg"; do \
			if [ "$attempt" -ge 12 ]; then \
				echo "publish failed for $pkg after $attempt attempts"; \
				exit 1; \
			fi; \
			echo "retry $attempt for $pkg after index propagation wait"; \
			attempt=$((attempt + 1)); \
			sleep 15; \
		done; \
		sleep 10; \
	done

release-check: check publish-dry-run

# Compile generated fixture adapters and strictly type-check their TS contracts.
conformance ts_compiler="tsc":
    #!/usr/bin/env bash
    set -euo pipefail
    generated_dir="$(pwd)/target/conformance-ts"
    TRACEN_CONFORMANCE_TS_DIR="$generated_dir" cargo test --locked --manifest-path crates/tracen_pack/tests/fixtures/generated-packs/Cargo.toml
    "{{ts_compiler}}" --strict --noEmit --skipLibCheck --target ES2020 --moduleResolution node "$generated_dir"/*.ts
