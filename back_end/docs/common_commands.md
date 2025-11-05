# Common Commands Reference

## Miscellaneous

```bash
# Finding which scripts used a specific word/phrase
grep -r "what-you-want-to-search" --include="*.py"

# Multi-branch text replacement commands
# Replace text in specific file type across all production branches
find /path/to/paw-system/prod-* -name "*.py" -exec sed -i '' "s/old-text/new-text/g" {} \;

# Replace text in specific files across all branches (including main)
find /path/to/paw-system -name "target_file.py" -exec sed -i '' "s/old-text/new-text/g" {} \;

# Replace multiple patterns in one command
find /path/to/paw-system -name "*.py" -exec sed -i '' -e "s/pattern1/replacement1/g" -e "s/pattern2/replacement2/g" {} \;

# Remove entire sections between patterns (useful for removing obsolete code blocks)
find /path/to/paw-system -name "*.py" -exec sed -i '' '/start-pattern/,/end-pattern$/d' {} \;

# Remove specific lines across multiple files  
find /path/to/paw-system -name "*.py" -exec sed -i '' '/line-to-remove/d' {} \;

# Search for hardcoded references across all branches
grep -r "'old-name'" /path/to/paw-system --include="*.py" --include="*.yaml"

# Apply complex multi-line replacement (example for removing code sections)
for branch in prod-datahub_manager prod-pt-v0 prod-pt-v1 prod-rt-v1; do
  file="/path/to/paw-system/$branch/target_file.py"
  if [ -f "$file" ]; then
    # Custom sed replacement logic here
    sed '/start-pattern/,/end-pattern$/c\
    # Replacement content' "$file" > "$file.tmp" && mv "$file.tmp" "$file"
    echo "Updated $branch"
  fi
done
```

## Git Commands

### Daily Workflow
```bash
# Check status
git status
# Add all changes
git add -A
# Commit with message
git commit -m "Your commit message"
# Push to main branch
git push origin main
# Pull latest changes
git pull origin main
# Check commit history
git log --oneline -5
# Check log history
git log --all --graph
# Undo git commit that hasn't been pushed yet
git reset HEAD~
```

### Branch Management
```bash
# List all branches
git branch -a
# Create and switch to new branch
git checkout -b feature-branch
# Switch branches
git checkout main
git checkout production-server
# Delete local branch
git branch -d branch-name
# Push new branch to remote
git push -u origin branch-name
# Merge branch to current one
git merge branch-name -m "message"
```

### Worktree Management
```bash
# Create new branch and worktree
git worktree add ../new-branch -b new-branch
# Create worktree for existing branch
git worktree add ../existing-feature existing-branch
# List all worktrees
git worktree list
# Remove worktree
git worktree remove <path>
```

### Useful Git Commands
```bash
# See what changed in last commit
git diff HEAD~1..HEAD
# Reset hard to match remote
git reset --hard origin/main
# Check current commit hash
git rev-parse HEAD
# See files changed in a commit
git diff --name-only HEAD~1..HEAD
```

## tmux Commands

### Session Management
```bash
# Create new session
tmux new -s session-name
# List all sessions
tmux ls
# Attach to existing session
tmux attach -t session-name
# Kill session
tmux kill-session -t session-name
# Rename current session
Ctrl+B then $
```

### While Inside tmux
```bash
# Detach from session (keeps it running)
Ctrl+B then D
# Enter scroll/copy mode (notice that this freezes the screen so must q)
Ctrl+B then [
# Exit scroll mode
q or Escape
# Clear screen
Ctrl+L
# Kill current pane
Ctrl+B then x
```

### Window Management (Inside tmux)
```bash
# Create new window
Ctrl+B then C
# Switch between windows
Ctrl+B then 0-9 (window number)
# Next/Previous window
Ctrl+B then N (next)
Ctrl+B then P (previous)
# List windows
Ctrl+B then W
```

## Server Management

### Process Management
```bash
# Find process by name
ps aux | grep process-name
# Kill process by PID
kill PID
# Kill all processes matching name
pkill -f "process-name"
# Check what's using a port
lsof -i :8050
```

### Service Management (systemd)
```bash
# Check service status
systemctl status service-name
# Start/Stop/Restart service
systemctl daemon-reload 
systemctl start service-name
systemctl stop service-name
systemctl restart service-name
# Enable service to start on boot
systemctl enable service-name
# View service logs
journalctl -u service-name -f        # Follow logs
journalctl -u service-name -n 100    # Last 100 lines
```

### File Management
```bash
# Create directory
mkdir -p /path/to/directory
# Remove directory and contents
rm -rf directory-name
# Copy with backup
cp -r source dest_backup
# Move/Rename
mv old-name new-name
# Check disk usage
df -h
# Check directory size
du -sh directory-name
```

## Python/pip Commands

### Virtual Environment
```bash
# Create virtual environment
python3 -m venv venv
# Activate virtual environment
source venv/bin/activate
# Deactivate
deactivate
# Install requirements
pip install -r requirements.txt
# Install with root user warning suppressed
pip install -r requirements.txt --root-user-action=ignore
```

## Useful Shell Commands

### Text Processing
```bash
# View file contents
cat filename
# View with line numbers
cat -n filename
# View first/last N lines
head -20 filename
tail -20 filename
# Follow log file in real-time (Exit with Ctrl+C)
tail -f logfile.log
# Search in files
grep "search-term" filename
grep -r "search-term" directory/
```

### Navigation
```bash
# Print working directory
pwd
# List files
ls -la              # All files with details
ls -lt              # Sort by time
ls -lh              # Human-readable sizes
# Change directory
cd /path/to/directory
cd ..               # Go up one level
cd ~                # Go to home directory
cd -                # Go to previous directory
```

### Permissions
```bash
# Make file executable
chmod +x script.sh
# Change ownership
chown user:group file
# View file permissions
ls -la filename
```

## PAW-Specific Commands

### On Server
```bash
# Check trading logs for a branch
tmux attach -t branch_name
# Check dashboard logs
journalctl -u paw-dashboard -f
# Restart dashboard
systemctl restart paw-dashboard
# Check datahub logs
journalctl -u paw-datahub -f
# Restart datahub
systemctl restart paw-datahub
```