# HDMF development commands. Run `just` to list them.

# Run the tests: `just test` lists the ways, e.g. `just test unit`, `just test linkml -q`
mod test "tests/justfile"

# List the recipes
default:
    @just --list --unsorted
