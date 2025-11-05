# Contributing to the PAW system

We maintain two kinds of branches:
1. production branches (start with prod-)
2. development branches (starts with anything that is not prod-)

The idea is that we have to be careful editing and updating prod- branches, since we can assume they are being run by some user in the background; hence, we should also do a PR if we want to update a prod- branch. For development branches, we can assume no one else is using it in a consequential manner, so we can freely make changes to it and improve it.

## Best practice for workflow
1. Work on a development branch
2. Create a PR into main when stable
3. If the update is necessary or important for production branches, then create a PR to each branch that would use it

### When starting/resuming in a development branch worktree
git fetch origin
git rebase origin/your-branch-name

### When ready to merge
Create a pull request to merge into main:
```bash
git push origin your-branch-name
git checkout main
git pull origin main
gh pr create --title "Your PR title" --body "Description of changes"
# After PR is approved and merged, clean up
git branch -d your-branch-name
git push origin --delete your-branch-name
```

## Common pitfalls to avoid
1. DON'T make unrelated changes in the same development branch
2. DON'T work directly in production branches
3. DON'T let development branches diverge too far from main (rebase regularly via `git rebase origin/main` to stay current with the lastest changes); note that we sometimes do want production branches to diverge from main however, especially when they serve special purposes, so those do not have to be regularly rebased