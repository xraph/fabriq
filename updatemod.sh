for f in $(find . \( -path './.worktrees' -o -path './.claude' \) -prune -o -name go.mod -print); do
  (cd "$(dirname "$f")" && echo "Executing go mod tidy in: $(pwd)" && GOWORK=off go mod tidy)
done
