#!/usr/bin/env bash
# count-lines.sh: non-blank lines of the durable-log crate, split into production and test.
# Production: src/ minus #[cfg(test)] and #[cfg(all(test, ...))] modules. Test: those modules plus tests/.
set -eu
cd "$(dirname "$0")/.."
prod=0; inline_test=0
for f in $(find src -name '*.rs' | sort); do
  # A #[cfg(test)] line followed by `mod ...` starts a test module that runs to the end of the file (the crate
  # style keeps test modules last).
  read -r p t < <(awk '
    /^#\[cfg\((all\()?test[,)]/ { pending = 1; next }
    pending && /^(pub(\(crate\))? )?mod / { intest = 1 }
    { pending = 0 }
    NF == 0 { next }
    { if (intest) t++; else p++ }
    END { print p + 0, t + 0 }' "$f")
  prod=$((prod + p)); inline_test=$((inline_test + t))
done
ext=0
if [ -d tests ]; then ext=$(find tests -name '*.rs' -print0 | xargs -0 -r cat | grep -c -v '^[[:space:]]*$' || true); fi
echo "production: $prod"
echo "test: $((inline_test + ext)) (in src: $inline_test, in tests/: $ext)"
