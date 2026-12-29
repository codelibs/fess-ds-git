Git Data Store for Fess
[![Java CI with Maven](https://github.com/codelibs/fess-ds-git/actions/workflows/maven.yml/badge.svg)](https://github.com/codelibs/fess-ds-git/actions/workflows/maven.yml)
==========================

## Overview

Git Data Store is an extension for Fess Data Store Crawling.

## Installation

Install it from the Fess admin UI, under System > Plugin, or place the jar
manually:

1. Download `fess-ds-git-X.X.X.jar` from the
   [CodeLibs repository](https://maven.codelibs.org/release/org/codelibs/fess/fess-ds-git/)
   (15.7.0 and earlier are on
   [Maven Central](https://repo1.maven.org/maven2/org/codelibs/fess/fess-ds-git/)).
2. Copy it to `$FESS_HOME/app/WEB-INF/plugin` (`/usr/share/fess/app/WEB-INF/plugin`
   for a package install).
3. Restart Fess.

## Getting Started

### Sample DataStore Setting

Parameter:

```
uri=https://github.com/codelibs/fess-ds-git.git
base_url=https://github.com/codelibs/fess-ds-git/blob/main/
extractors=text/.*:textExtractor,application/xml:textExtractor,application/javascript:textExtractor,
prev_commit_id=
```

Script:

```
url=url
host="github.com"
site="github.com/codelibs/fess-ds-git/" + path
title=name
content=content
cache=""
digest=author.getName()
anchor=
content_length=contentLength
last_modified=timestamp
mimetype=mimetype
```

Note: the `username`/`password` parameters (used only for Git authentication) are intentionally excluded
from the script-evaluation context, so they cannot be referenced from the `Script` mapping above (e.g.
`digest=username` will evaluate to `null`). This is a security fix -- previously they were available to
custom scripts and could be inadvertently indexed. Scripts that relied on `username`/`password` fields need
to be updated to no longer reference them.

### Incremental Crawling and Removed Files

The first run indexes the whole tree. Later runs index only the difference from `prev_commit_id`, which the
plugin records after each run, and delete the documents of removed and renamed files (this needs `base_url`).
If such a document cannot be deleted, the run records a failure URL and leaves `prev_commit_id` as it was, so the
next run processes the same difference again. The same happens when a request to the search engine fails and leaves
documents out of the index. A file that fails on its own does not hold `prev_commit_id` back.
Because unchanged files are not written again, the documents of this plugin have no expiration date:

- They are not removed by "Delete old documents". To remove all documents of a configuration, delete them
  in the administration screen.
- Fess removes the documents of older runs only after a run that indexed the whole tree, for example after
  `uri` or `commit_id` changed. A failed or incremental run removes nothing but the deleted and renamed files.
  That removal also takes documents which still have an expiration date from 15.10 or earlier, unless
  `keep_expires_docs=true` is set.
- Leave `delete_old_docs` unset. With `delete_old_docs=false`, the documents of files that are gone by the time of
  a full index stay in the index.
- A change to the permissions, labels or virtual hosts of the configuration does not reach unchanged files:
  clear `prev_commit_id` to index the whole tree again.
- After an upgrade from 15.10 or earlier, the next run indexes the whole tree once. Remove the
  `delete_old_docs=false` line recommended by those releases before that run. A configuration with
  `prev_commit_id` but without `prev_source_ref` (last run on 15.7 or earlier, or set by hand) is not
  detected: clear `prev_commit_id` once.

### Persistent Repository (`repository_path`)

By default the crawler clones into a fresh temporary directory on every run and deletes it afterwards.
Set `repository_path` to a persistent directory to keep the local clone between runs:

```
repository_path=/var/lib/fess/git/fess-ds-git
```

With a persistent path, each run only fetches new commits instead of cloning from scratch, which makes
repeated/incremental crawls of large repositories considerably faster. The trade-off is disk usage: the
clone (all fetched branches and their history) stays on disk between runs.

Caveats:

- The advisory lock that protects `repository_path` across overlapping crawls is implemented with
  `FileChannel.tryLock()`, an OS-level file lock. Its behavior on network filesystems (NFS/SMB/etc.) is
  filesystem- and OS-dependent and is not guaranteed to provide exclusion across different hosts. For
  multi-node deployments, prefer local disk for `repository_path`, or independently verify file-locking
  semantics on your target filesystem before relying on it.
- Stale-lock cleanup assumes this plugin's own advisory lock is the only coordination mechanism for the
  directory. Do not point `repository_path` at a directory that other tools (a manual `git gc`/`git fsck`,
  backup scripts, etc.) might also operate on concurrently: once the lock is held, cleanup deletes any
  `*.lock` file found under `.git`, regardless of who created it.
- Windows file-lock and file-deletion semantics for this feature have not been specifically verified.
