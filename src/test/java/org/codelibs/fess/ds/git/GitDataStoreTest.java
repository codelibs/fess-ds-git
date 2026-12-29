/*
 * Copyright 2012-2025 CodeLibs Project and the Others.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied. See the License for the specific language
 * governing permissions and limitations under the License.
 */
package org.codelibs.fess.ds.git;

import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.commons.io.output.DeferredFileOutputStream;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.codelibs.fess.crawler.entity.ExtractData;
import org.codelibs.fess.crawler.exception.ExtractException;
import org.codelibs.fess.crawler.extractor.Extractor;
import org.codelibs.fess.crawler.filter.UrlFilter;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.opensearch.client.IndexingFailureException;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.helper.CrawlingInfoHelper;
import org.codelibs.fess.helper.IndexingHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.opensearch.client.BulkRejectedException;
import org.codelibs.fess.opensearch.client.SearchEngineClient;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.util.ComponentUtil;
import org.codelibs.fess.ds.git.UnitDsTestCase;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.diff.DiffEntry;
import org.eclipse.jgit.diff.DiffFormatter;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.storage.file.FileRepositoryBuilder;
import org.eclipse.jgit.transport.FetchResult;
import org.eclipse.jgit.transport.RefSpec;
import org.codelibs.fess.app.service.FailureUrlService;
import org.codelibs.fess.crawler.exception.CrawlingAccessException;
import org.codelibs.fess.opensearch.config.exentity.CrawlingConfig;
import org.codelibs.fess.opensearch.config.exentity.FailureUrl;

public class GitDataStoreTest extends UnitDsTestCase {

    private final List<File> tempDirs = new ArrayList<>();

    @Override
    protected String prepareConfigFile() {
        return "test_app.xml";
    }

    @Override
    protected boolean isSuppressTestCaseTransaction() {
        return true;
    }

    @Override
    public void setUp(TestInfo testInfo) throws Exception {
        super.setUp(testInfo);
    }

    @Override
    public void tearDown(TestInfo testInfo) throws Exception {
        for (final File dir : tempDirs) {
            deleteDirectory(dir);
        }
        tempDirs.clear();
        ComponentUtil.setFessConfig(null);
        super.tearDown(testInfo);
    }

    private String urlFor(final String baseUrl, final String path) {
        final DataStoreParams params = new DataStoreParams();
        if (baseUrl != null) {
            params.put("base_url", baseUrl);
        }
        return new GitDataStore().getUrl(params, path);
    }

    @Test
    public void test_getUrl_plainPathUnchanged() {
        assertEquals("https://github.com/org/repo/blob/main/src/main/App.java",
                urlFor("https://github.com/org/repo/blob/main/", "src/main/App.java"));
    }

    @Test
    public void test_getUrl_spaceAndNonAsciiUnchanged() {
        assertEquals("https://github.com/org/repo/blob/main/my docs/\u65e5\u672c\u8a9e.txt",
                urlFor("https://github.com/org/repo/blob/main/", "my docs/\u65e5\u672c\u8a9e.txt"));
    }

    @Test
    public void test_getUrl_percentIsEncoded() {
        assertEquals("https://github.com/org/repo/blob/main/100%25.txt", urlFor("https://github.com/org/repo/blob/main/", "100%.txt"));
    }

    @Test
    public void test_getUrl_hashIsEncoded() {
        assertEquals("https://github.com/org/repo/blob/main/a%23b.txt", urlFor("https://github.com/org/repo/blob/main/", "a#b.txt"));
    }

    @Test
    public void test_getUrl_questionMarkIsEncoded() {
        assertEquals("https://github.com/org/repo/blob/main/a%3Fb.txt", urlFor("https://github.com/org/repo/blob/main/", "a?b.txt"));
    }

    @Test
    public void test_getUrl_allReservedCharactersTogether() {
        // '%' is encoded in the same pass, so the '%' of '%23' / '%3F' is never encoded again.
        assertEquals("https://github.com/org/repo/blob/main/dir/50%25%23%3F.txt",
                urlFor("https://github.com/org/repo/blob/main/", "dir/50%#?.txt"));
    }

    @Test
    public void test_getUrl_slashIsPreserved() {
        assertEquals("https://github.com/org/repo/blob/main/a/b%23c/d.txt",
                urlFor("https://github.com/org/repo/blob/main/", "a/b#c/d.txt"));
    }

    @Test
    public void test_getUrl_blankBaseUrlIsEmpty() {
        assertEquals("", urlFor(null, "a#b.txt"));
        assertEquals("", urlFor("", "a#b.txt"));
        assertEquals("", urlFor("  ", "a#b.txt"));
    }

    /**
     * Creates a local scratch Git repository with the given initial branch and file contents,
     * committing all files in a single commit. The returned directory can be used as a Git {@code uri}.
     */
    private File createLocalRepo(final String initialBranch, final Map<String, String> files) throws Exception {
        final File dir = Files.createTempDirectory("fess-ds-git-src-").toFile();
        tempDirs.add(dir);
        try (Git git = Git.init().setInitialBranch(initialBranch).setDirectory(dir).call()) {
            addAndCommit(git, dir, files, "initial commit");
        }
        return dir;
    }

    /**
     * Creates a local scratch Git repository that advertises no {@code HEAD} ref, committing {@code files} on
     * {@code realBranch}.
     * <p>
     * Pointing {@code HEAD} at a branch that does not exist makes JGit drop it from the ref advertisement: a
     * broken symbolic ref is removed by {@code RefDirectory} ("A broken symbolic reference, we have to drop it
     * from the collections the client is about to receive") and {@code RefAdvertiser} skips any ref with a
     * {@code null} object id. This is the only way to produce the "{@code HEAD} is not advertised" condition
     * over the local {@code file://} transport, which advertises {@code HEAD} for an ordinary remote -- and
     * that condition is exactly what a protocol-v2 re-crawl hits once the local {@code HEAD} is born, so it
     * reproduces the reported failure's precondition without needing an HTTP/v2 test server.
     * </p>
     */
    private File createRepoWithUnadvertisedHead(final String realBranch, final Map<String, String> files) throws Exception {
        final File dir = Files.createTempDirectory("fess-ds-git-nohead-").toFile();
        tempDirs.add(dir);
        try (Git git = Git.init().setInitialBranch(realBranch).setDirectory(dir).call()) {
            addAndCommit(git, dir, files, "initial commit");
            git.getRepository().updateRef(org.eclipse.jgit.lib.Constants.HEAD).link("refs/heads/nonexistent-branch");
        }
        return dir;
    }

    /** Writes the given files into the repository working tree and creates a single commit. */
    private RevCommit addAndCommit(final Git git, final File dir, final Map<String, String> files, final String message) throws Exception {
        for (final Map.Entry<String, String> entry : files.entrySet()) {
            final File f = new File(dir, entry.getKey());
            if (f.getParentFile() != null) {
                f.getParentFile().mkdirs();
            }
            try (FileOutputStream out = new FileOutputStream(f)) {
                out.write(entry.getValue().getBytes());
            }
            git.add().addFilepattern(entry.getKey()).call();
        }
        // Ignore the developer's global commit.gpgsign/gpg.format: JGit cannot sign with ssh keys.
        return git.commit()
                .setSign(false)
                .setMessage(message)
                .setAuthor("Test Author", "author@example.com")
                .setCommitter("Test Committer", "committer@example.com")
                .call();
    }

    // Hermetic fixture (no network/GitHub dependency): a local scratch repository standing in for the
    // previous live "https://github.com/codelibs/fess-ds-git.git" clone. Since @Test annotations are fixed
    // (they now actually run in CI), this test must not depend on network/GitHub availability.
    @Test
    public void test_storeData() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("pom.xml", "<project/>");
        files.put("README.md", "hello world");
        files.put("src/main/java/App.java", "public class App {}");
        final File remote = createLocalRepo("main", files);

        DataStoreParams params = new DataStoreParams();
        params.put("uri", remote.getAbsolutePath());
        params.put("base_url", "https://github.com/codelibs/fess-ds-git/blob/main/");
        params.put("extractors",
                "text/.*:textExtractor,application/xml:textExtractor,application/javascript:textExtractor,application/json:textExtractor,application/x-sh:textExtractor,application/x-bat:textExtractor,audio/.*:filenameExtractor,chemical/.*:filenameExtractor,image/.*:filenameExtractor,model/.*:filenameExtractor,video/.*:filenameExtractor,");
        final List<String> urlList = new ArrayList<>();
        GitDataStore dataStore = newCollectingDataStore(urlList);
        dataStore.storeData(null, null, params, null, null);

        assertTrue(urlList.stream().anyMatch(s -> s.endsWith("pom.xml")));
        assertTrue(urlList.size() > 0);
    }

    @Test
    public void test_storeData_withoutUri() {
        DataStoreParams params = new DataStoreParams();
        GitDataStore dataStore = new GitDataStore();
        try {
            dataStore.storeData(null, null, params, null, null);
            fail("Expected DataStoreException");
        } catch (DataStoreException e) {
            assertEquals("uri is required.", e.getMessage());
        }
    }

    // Fix #2: the remote's actual default branch (e.g. "main") must be resolved and checked out,
    // instead of blindly trusting the JGit-default local "HEAD" (refs/heads/master), which would
    // otherwise throw RefNotFoundException/NoHeadException on every run.
    @Test
    public void test_storeData_defaultBranchMain() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("README.md", "hello world");
        files.put("pom.xml", "<project/>");
        final File remote = createLocalRepo("main", files);

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", remote.getAbsolutePath());
        final List<String> urlList = new ArrayList<>();
        final GitDataStore dataStore = new GitDataStore() {
            @Override
            protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
                return new MockUrlFilter();
            }

            @Override
            protected void processFile(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
                    final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Map<String, Object> configMap) {
                urlList.add(((DiffEntry) configMap.get(DIFF_ENTRY)).getNewPath());
            }
        };
        dataStore.storeData(null, null, params, null, null);

        assertTrue(urlList.contains("README.md"));
        assertTrue(urlList.contains("pom.xml"));
    }

    /**
     * Creates a bare repository whose pack carries a bitmap index ({@code *.bitmap}), which is what
     * {@code git gc} leaves behind in a bare repository. Serving such a repository makes JGit read the bitmap
     * index with {@code com.googlecode.javaewah}, an artifact that the shaded plugin jar has to bundle.
     */
    private File createBareRepoWithBitmapIndex(final Map<String, String> files) throws Exception {
        final File source = createLocalRepo("main", files);
        final File bare = Files.createTempDirectory("fess-ds-git-bitmap-").toFile();
        tempDirs.add(bare);
        try (Git git = Git.cloneRepository().setURI(source.getAbsolutePath()).setDirectory(bare).setBare(true).call()) {
            git.gc().call();
        }
        final File[] bitmaps = new File(bare, "objects/pack").listFiles((dir, name) -> name.endsWith(".bitmap"));
        assertNotNull(bitmaps);
        assertTrue("fixture must contain a pack bitmap index", bitmaps.length > 0);
        return bare;
    }

    // The shaded plugin jar must bundle JavaEWAH: without it, a bare repository with a pack bitmap index fails
    // with "TransportException: remote: internal server error" (NoClassDefFoundError on the serving side).
    // The unit-test classpath always has JavaEWAH, so this guards the crawl path; the bundling itself is
    // enforced by the shade includes in pom.xml.
    @Test
    public void test_storeData_bareRepositoryWithBitmapIndex() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("README.md", "hello world");
        files.put("pom.xml", "<project/>");
        final File remote = createBareRepoWithBitmapIndex(files);

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", remote.getAbsolutePath());
        final List<String> urlList = new ArrayList<>();
        newCollectingDataStore(urlList).storeData(null, null, params, null, null);

        assertTrue(urlList.contains("README.md"));
        assertTrue(urlList.contains("pom.xml"));
    }

    // JGit can still be removing its own files (e.g. gc.log.lock) while the temporary repository is deleted, which
    // makes a walk over it throw UncheckedIOException. An unreadable directory raises the same error every time.
    @Test
    public void test_storeData_temporaryRepositoryCleanupDoesNotFailTheCrawl() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final DataStoreParams params = new DataStoreParams();
        params.put("uri", repo[0]);
        final AtomicReference<File> tempRepository = new AtomicReference<>();
        final File outside = Files.createTempDirectory("fess-ds-git-outside-").toFile();
        tempDirs.add(outside);
        final File outsideFile = new File(outside, "keep.txt");
        Files.writeString(outsideFile.toPath(), "keep");

        new GitDataStore() {
            @Override
            protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
                return new MockUrlFilter();
            }

            @Override
            protected void processFile(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
                    final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Map<String, Object> configMap) {
                tempRepository.set((File) configMap.get(TEMP_REPOSITORY_PATH));
                final File unreadable = new File(tempRepository.get(), "unreadable");
                if (!unreadable.mkdir()) {
                    return; // set up by the first file
                }
                unreadable.setReadable(false);
                // a repository may hold a symbolic link which leads out of it
                try {
                    Files.createSymbolicLink(tempRepository.get().toPath().resolve("link"), outside.toPath());
                } catch (final IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }.storeData(null, null, params, null, null);

        assertFalse("the temporary repository is deleted", tempRepository.get().exists());
        assertTrue("a link is not followed", outsideFile.exists());
    }

    /** Creates a local repo on branch "main" with two commits; returns [repoDir, firstCommitSha]. HEAD points at the second commit. */
    private String[] createTwoCommitRepo() throws Exception {
        final File dir = Files.createTempDirectory("fess-ds-git-src-").toFile();
        tempDirs.add(dir);
        final String firstCommit;
        try (Git git = Git.init().setInitialBranch("main").setDirectory(dir).call()) {
            final Map<String, String> first = new LinkedHashMap<>();
            first.put("a.txt", "first");
            firstCommit = addAndCommit(git, dir, first, "c1").name();
            final Map<String, String> second = new LinkedHashMap<>();
            second.put("b.txt", "second");
            addAndCommit(git, dir, second, "c2");
        }
        return new String[] { dir.getAbsolutePath(), firstCommit };
    }

    private GitDataStore newCollectingDataStore(final List<String> urlList) {
        return new GitDataStore() {
            @Override
            protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
                return new MockUrlFilter();
            }

            @Override
            protected void processFile(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
                    final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Map<String, Object> configMap) {
                urlList.add(((DiffEntry) configMap.get(DIFF_ENTRY)).getNewPath());
            }
        };
    }

    // Fix #1: an unresolvable commit_id must fail fast with a clear message, before any diff/delete can run.
    @Test
    public void test_resolveToCommitId() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File repoDir = createLocalRepo("main", files);
        final GitDataStore dataStore = new GitDataStore();
        try (Git git = Git.open(repoDir)) {
            final Repository repo = git.getRepository();
            assertNotNull(dataStore.resolveToCommitId(repo, "HEAD", "refs/heads/main"));
            try {
                dataStore.resolveToCommitId(repo, "ghost-branch", "refs/heads/ghost-branch");
                fail("Expected DataStoreException");
            } catch (final DataStoreException e) {
                // The message reports the ref that actually failed to resolve (the resolvedCommitId), and
                // includes the originally configured commit_id for context.
                assertTrue(e.getMessage().contains("Could not resolve commit_id 'refs/heads/ghost-branch'"));
                assertTrue(e.getMessage().contains("configured commit_id was 'ghost-branch'"));
            }
        }
    }

    // Fix #3: a stale JGit lock file left by a killed crawl under a persistent repository_path must be
    // removed automatically so the next run succeeds instead of failing identically forever.
    @Test
    public void test_storeData_removesStaleLockFile() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File remote = createLocalRepo("main", files);

        final File persistent = Files.createTempDirectory("fess-ds-git-persist-").toFile();
        tempDirs.add(persistent);
        try (Repository repo = FileRepositoryBuilder.create(new File(persistent, ".git"))) {
            repo.create();
        }
        final File refsHeads = new File(persistent, ".git/refs/heads");
        refsHeads.mkdirs();
        final File staleLock = new File(refsHeads, "main.lock");
        assertTrue(staleLock.createNewFile());

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", remote.getAbsolutePath());
        params.put("repository_path", persistent.getAbsolutePath());
        final List<String> urlList = new ArrayList<>();
        newCollectingDataStore(urlList).storeData(null, null, params, null, null);

        assertTrue(urlList.contains("a.txt"));
        assertFalse(staleLock.exists());
    }

    // Fix #3: while another crawl genuinely holds the advisory lock, a concurrent run must fail fast with a
    // clear message rather than corrupting the shared repository_path.
    @Test
    public void test_storeData_concurrentLockFailsFast() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File remote = createLocalRepo("main", files);

        final File persistent = Files.createTempDirectory("fess-ds-git-persist-").toFile();
        tempDirs.add(persistent);
        final File marker = new File(persistent, ".fess-ds-git.lock");
        try (FileChannel channel = FileChannel.open(marker.toPath(), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                FileLock held = channel.lock()) {
            final DataStoreParams params = new DataStoreParams();
            params.put("uri", remote.getAbsolutePath());
            params.put("repository_path", persistent.getAbsolutePath());
            final List<String> urlList = new ArrayList<>();
            try {
                newCollectingDataStore(urlList).storeData(null, null, params, null, null);
                fail("Expected DataStoreException");
            } catch (final DataStoreException e) {
                final String msg = e.getCause() != null ? e.getCause().getMessage() : e.getMessage();
                assertTrue(msg != null && msg.contains("Another crawl appears to be using repository_path"));
            }
        }
    }

    // Bug fix (post-review): deleteStaleLockFiles()'s Files.walk() can throw an UNCHECKED
    // java.io.UncheckedIOException mid-traversal (e.g. AccessDeniedException on a subdirectory another tool
    // is concurrently touching -- exactly the scenario this PR's own README caveat warns about), which is NOT
    // caught by the existing `catch (final IOException e)` clause. Since lockRepositoryPath() ->
    // deleteStaleLockFiles() is called from storeData() with no surrounding try/catch, an uncaught
    // UncheckedIOException here would propagate straight out of storeData(), skipping the try/finally that
    // calls releaseRepositoryLock() -- leaking the just-acquired advisory FileLock for the life of the JVM
    // and blocking every future crawl of this repository_path.
    @Test
    public void test_storeData_staleLockScanIOErrorDoesNotLeakLock() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File remote = createLocalRepo("main", files);

        final File persistent = Files.createTempDirectory("fess-ds-git-persist-").toFile();
        tempDirs.add(persistent);
        try (Repository repo = FileRepositoryBuilder.create(new File(persistent, ".git"))) {
            repo.create();
        }
        // An unreadable/unsearchable subdirectory under .git makes Files.walk() throw UncheckedIOException
        // mid-traversal (AccessDeniedException while trying to list it), rather than at the initial walk()
        // call -- reproducing the real-world "another tool touching .git concurrently" failure mode.
        final File unreadableDir = new File(persistent, ".git/unreadable-by-another-tool");
        assertTrue(unreadableDir.mkdirs());
        unreadableDir.setExecutable(false);
        unreadableDir.setReadable(false);
        // On a platform/user (e.g. root) where directory permission bits are not enforced, this
        // reproduction cannot fire; skip rather than risk a flaky/misleading pass or failure.
        org.junit.jupiter.api.Assumptions.assumeFalse(unreadableDir.canRead(),
                "Directory read permission is not enforced for the current user; skipping.");

        try {
            final DataStoreParams params = new DataStoreParams();
            params.put("uri", remote.getAbsolutePath());
            params.put("repository_path", persistent.getAbsolutePath());
            final List<String> urlList = new ArrayList<>();
            newCollectingDataStore(urlList).storeData(null, null, params, null, null);

            // The scan failure must be swallowed (logged) and the crawl must complete normally.
            assertTrue(urlList.contains("a.txt"));

            // The advisory lock must have been released -- a fresh, independent lock attempt on the same
            // marker file (from this same JVM) must succeed. Pre-fix, the lock leaks and this would throw
            // OverlappingFileLockException.
            final File marker = new File(persistent, ".fess-ds-git.lock");
            try (FileChannel channel = FileChannel.open(marker.toPath(), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                    FileLock lock = channel.tryLock()) {
                assertNotNull(lock);
            }
        } finally {
            // Restore permissions so tearDown's deleteDirectory() can actually remove the temp tree.
            unreadableDir.setReadable(true);
            unreadableDir.setExecutable(true);
        }
    }

    // Fix (this review): deleteStaleLockFiles() catches only the IOException/UncheckedIOException family that
    // Files.walk() can throw. Any OTHER throwable it raises (e.g. a SecurityException under a SecurityManager)
    // would, pre-fix, escape lockRepositoryPath() -- which has already stored the just-acquired advisory lock
    // in the caller's map and has no surrounding try/catch in storeData() -- and leak that FileLock for the
    // life of the JVM, blocking every future crawl of this repository_path. lockRepositoryPath() must release
    // the lock on ANY throw from the stale-lock scan, not just on the IOException family.
    @Test
    public void test_storeData_staleLockScanRuntimeErrorDoesNotLeakLock() throws Exception {
        final File persistent = Files.createTempDirectory("fess-ds-git-persist-").toFile();
        tempDirs.add(persistent);

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", "https://example.invalid/repo.git"); // never reached: the scan fails first
        params.put("repository_path", persistent.getAbsolutePath());

        final GitDataStore dataStore = new GitDataStore() {
            @Override
            protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
                return new MockUrlFilter();
            }

            @Override
            protected void deleteStaleLockFiles(final File gitDir) {
                // A non-IOException throwable from the scan (the IOException family is already handled inside
                // deleteStaleLockFiles); this stands in for e.g. a SecurityException.
                throw new IllegalStateException("simulated non-IOException scan failure");
            }
        };

        try {
            dataStore.storeData(null, null, params, null, null);
            fail("Expected IllegalStateException");
        } catch (final IllegalStateException e) {
            assertEquals("simulated non-IOException scan failure", e.getMessage());
        }

        // The advisory lock must have been released despite the non-IOException scan failure: a fresh,
        // independent lock attempt on the same marker (from this same JVM) must succeed. Pre-fix, the lock
        // leaks and tryLock() would throw OverlappingFileLockException / return null.
        final File marker = new File(persistent, ".fess-ds-git.lock");
        try (FileChannel channel = FileChannel.open(marker.toPath(), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                FileLock lock = channel.tryLock()) {
            assertNotNull(lock);
        }
    }

    // Fix #5: a first run killed mid-initialization can leave repository_path/.git as a partial skeleton.
    // JGit's repository.create() writes .git/config LAST (cfg.save()) and refuses to re-run once config
    // exists, so an interrupted create() leaves a .git that JGit cannot open (no object database / HEAD /
    // config). The pre-existing check only skipped create() when .git already existed, so every subsequent
    // run reused the unopenable partial repo and failed identically forever. The partial .git must be
    // discarded and re-created so the next run succeeds -- the same "repeated-crawl failure" class the
    // stale-.lock-file fix addresses, but for the narrower interrupted-initial-creation window.
    @Test
    public void test_storeData_recreatesIncompleteRepository() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File remote = createLocalRepo("main", files);

        final File persistent = Files.createTempDirectory("fess-ds-git-persist-").toFile();
        tempDirs.add(persistent);
        // Simulate a create() killed mid-initialization: .git exists with only refs/ (no HEAD, no object
        // database, no config). This is the hardest case for a heal -- a plain re-create() cannot repair it
        // because refs.create() throws (mkdir on the already-existing refs/), so the partial .git must be
        // deleted before re-creating.
        final File refsDir = new File(persistent, ".git/refs");
        assertTrue(refsDir.mkdirs());
        assertFalse(new File(persistent, ".git/config").exists());

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", remote.getAbsolutePath());
        params.put("repository_path", persistent.getAbsolutePath());

        // Run 1: the partial repo must be healed and the crawl must complete (pre-fix, this run throws).
        final List<String> firstRun = new ArrayList<>();
        newCollectingDataStore(firstRun).storeData(null, null, params, null, null);
        assertTrue(firstRun.contains("a.txt"));
        assertTrue(new File(persistent, ".git/config").exists());

        // A sentinel written inside the now-valid .git proves run 2 does NOT re-delete it: because the
        // remote is always reachable here, a wrongful re-delete would still re-fetch and collect a.txt, so
        // "second run succeeds" alone cannot distinguish "left untouched" from "deleted and rebuilt".
        final File sentinel = new File(persistent, ".git/fess-heal-sentinel");
        assertTrue(sentinel.createNewFile());

        // Run 2: the now-valid repository (config present) must be left untouched and reused, not re-deleted.
        final List<String> secondRun = new ArrayList<>();
        newCollectingDataStore(secondRun).storeData(null, null, params, null, null);
        assertTrue(secondRun.contains("a.txt"));
        assertTrue(sentinel.exists());
    }

    // Unchanged files are never processed again by a later diff, so no run may give a document an expiration date,
    // and the stale document sweep may only follow a run that indexed the whole tree.
    @Test
    public void test_store_fullIndexHasNoExpiresAndKeepsTheSweep() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final List<Map<String, Object>> defaults = new ArrayList<>();
        final DataStoreParams params = new DataStoreParams();

        runStore("uri=" + repo[0], params, defaults);

        assertEquals("every file is indexed", 2, defaults.size());
        assertFalse("documents must not expire", defaults.get(0).containsKey(ComponentUtil.getFessConfig().getIndexFieldExpires()));
        assertNull("the sweep setting is left alone", params.getAsString("delete_old_docs"));
    }

    // Releases up to 15.10 gave the documents an expiration date, and Fess's sweep skips those unless it is told not to.
    @Test
    public void test_store_fullIndexSweepsExpiringDocuments() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final DataStoreParams params = new DataStoreParams();

        runStore("uri=" + repo[0], params, new ArrayList<>());

        assertEquals("false", params.getAsString("keep_expires_docs"));
    }

    @Test
    public void test_store_fullIndexKeepsTheConfiguredExpiresSetting() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final DataStoreParams params = new DataStoreParams();

        runStore("uri=" + repo[0] + "\nkeep_expires_docs=true", params, new ArrayList<>());

        assertEquals("true", params.getAsString("keep_expires_docs"));
    }

    @Test
    public void test_store_diffRunDisablesTheSweep() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final List<Map<String, Object>> defaults = new ArrayList<>();
        final DataStoreParams params = new DataStoreParams();

        runStore("uri=" + repo[0] + "\ndelete_old_docs=true\nprev_commit_id=" + repo[1], params, defaults);

        assertEquals("only the added file is indexed", 1, defaults.size());
        assertEquals("false", params.getAsString("delete_old_docs"));
    }

    @Test
    public void test_store_failedRunDisablesTheSweep() throws Exception {
        final DataStoreParams params = new DataStoreParams();

        try {
            runStore("uri=/nonexistent/fess-ds-git", params, new ArrayList<>());
            fail("an unreachable repository must fail the crawl");
        } catch (final DataStoreException e) {
            // expected
        }

        assertEquals("false", params.getAsString("delete_old_docs"));
    }

    // A source ref recorded before the index format changed belongs to documents that still expire.
    @Test
    public void test_store_reindexesOnceAfterAnUpgrade() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final List<Map<String, Object>> defaults = new ArrayList<>();

        runStore("uri=" + repo[0] + "\nprev_commit_id=" + repo[1] + "\nprev_source_ref=" + repo[0] + "#refs/heads/main",
                new DataStoreParams(), defaults);

        assertEquals("every file is indexed again", 2, defaults.size());
    }

    // A stopped crawl did not reach every file, so it must neither move prev_commit_id forward nor let Fess sweep.
    @Test
    public void test_store_stoppedCrawlSavesNoCursor() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final List<String> processed = new ArrayList<>();
        final AtomicBoolean updated = new AtomicBoolean();
        final DataStoreParams params = new DataStoreParams();
        ComponentUtil.register(new CrawlingInfoHelper(), "crawlingInfoHelper");
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final DataConfig dataConfig = new DataConfig();
        dataConfig.setHandlerParameter("uri=" + repo[0]);
        dataConfig.setHandlerScript("url=url");
        dataConfig.setBoost(1.0f);

        new GitDataStore() {
            @Override
            protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
                return new MockUrlFilter();
            }

            @Override
            protected void processFile(final DataConfig config, final IndexUpdateCallback callback, final DataStoreParams paramMap,
                    final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Map<String, Object> configMap) {
                processed.add(((DiffEntry) configMap.get(DIFF_ENTRY)).getNewPath());
                stop();
            }

            @Override
            protected void updateDataConfig(final DataConfig config, final String sourceRef, final ObjectId toCommitId) {
                updated.set(true);
            }
        }.store(dataConfig, null, params);

        assertEquals("no file is processed after the stop", 1, processed.size());
        assertFalse("the last commit id is not saved", updated.get());
        assertEquals("false", params.getAsString("delete_old_docs"));
    }

    // The last bulk request is sent by commit(), so prev_commit_id may only move forward once that has succeeded.
    @Test
    public void test_storeData_commitsBeforeSavingCursor() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final List<String> calls = new ArrayList<>();
        final DataStoreParams params = new DataStoreParams();
        params.put("uri", repo[0]);

        newCursorDataStore(calls).storeData(new DataConfig(), newCommitCallback(calls, null), params, null, null);

        assertEquals(List.of("commit", "save"), calls);
    }

    @Test
    public void test_storeData_failedCommitSavesNoCursor() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final List<String> calls = new ArrayList<>();
        final DataStoreParams params = new DataStoreParams();
        params.put("uri", repo[0]);
        final AtomicBoolean fullIndex = new AtomicBoolean();
        params.put(GitDataStore.FULL_INDEX, fullIndex);
        final IllegalStateException failure = new IllegalStateException("bulk request failed");

        try {
            newCursorDataStore(calls).storeData(new DataConfig(), newCommitCallback(calls, failure), params, null, null);
            fail("a failed commit must fail the crawl");
        } catch (final DataStoreException e) {
            assertEquals(failure, e.getCause());
        }

        assertEquals("prev_commit_id is not saved", List.of("commit"), calls);
        assertFalse("stale documents must be kept", fullIndex.get());
    }

    // The same document would be rejected again by every run, so it must not hold prev_commit_id back.
    @Test
    public void test_storeData_rejectedDocumentDoesNotHoldCursor() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final List<String> calls = new ArrayList<>();
        final DataStoreParams params = new DataStoreParams();
        params.put("uri", repo[0]);
        final AtomicBoolean fullIndex = new AtomicBoolean();
        params.put(GitDataStore.FULL_INDEX, fullIndex);

        newCursorDataStore(calls).storeData(new DataConfig(),
                newCommitCallback(calls, new BulkRejectedException("rejected", List.of(), false)), params, null, null);

        assertEquals(List.of("commit", "save"), calls);
        assertTrue("the whole tree was indexed", fullIndex.get());
    }

    // The search engine could not index documents which may be fine, so the next run has to send them again.
    @Test
    public void test_storeData_engineRejectionSavesNoCursor() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final List<String> calls = new ArrayList<>();
        final DataStoreParams params = new DataStoreParams();
        params.put("uri", repo[0]);
        final BulkRejectedException failure = new BulkRejectedException("rejected", List.of(), true);

        try {
            newCursorDataStore(calls).storeData(new DataConfig(), newCommitCallback(calls, failure), params, null, null);
            fail("a failed request must fail the crawl");
        } catch (final DataStoreException e) {
            assertEquals(failure, e.getCause());
        }

        assertEquals("prev_commit_id is not saved", List.of("commit"), calls);
    }

    // A bulk request which fails during the run is only counted by processFile, so the run has to ask for it.
    @Test
    public void test_storeData_indexingFailureDuringTheRunSavesNoCursor() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final List<String> calls = new ArrayList<>();
        final DataStoreParams params = new DataStoreParams();
        params.put("uri", repo[0]);
        final AtomicBoolean fullIndex = new AtomicBoolean();
        params.put(GitDataStore.FULL_INDEX, fullIndex);

        runWithFailingStore(params, calls, new IndexingFailureException("Failed to send documents.", new IllegalStateException("down")),
                true);

        assertEquals("prev_commit_id is not saved", List.of("store", "store", "commit"), calls);
        assertFalse("stale documents must be kept", fullIndex.get());
    }

    // The same file would fail again in every run, so it must not hold prev_commit_id back.
    @Test
    public void test_storeData_failedFileDoesNotHoldCursor() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final List<String> calls = new ArrayList<>();
        final DataStoreParams params = new DataStoreParams();
        params.put("uri", repo[0]);

        runWithFailingStore(params, calls, new IllegalStateException("broken document"), false);

        assertEquals(List.of("store", "store", "commit", "save"), calls);
    }

    /** Indexes two files, the first of which the callback fails to store. */
    private void runWithFailingStore(final DataStoreParams params, final List<String> calls, final RuntimeException failure,
            final boolean keptByCallback) {
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        registerFailureUrlRecorder(new ArrayList<>(), new ArrayList<>());
        final DataConfig dataConfig = new DataConfig();
        dataConfig.setId("1");
        final IndexUpdateCallback callback = new IndexUpdateCallback() {
            private boolean failed;

            @Override
            public void store(final DataStoreParams paramMap, final Map<String, Object> dataMap) {
                calls.add("store");
                if (!failed) {
                    failed = true;
                    throw failure;
                }
            }

            @Override
            public long getDocumentSize() {
                return 0L;
            }

            @Override
            public long getExecuteTime() {
                return 0L;
            }

            @Override
            public void commit() {
                calls.add("commit");
            }

            @Override
            public Throwable getFailure(final String configId) {
                return keptByCallback && failed && dataConfig.getConfigId().equals(configId) ? failure : null;
            }
        };

        new GitDataStore() {
            @Override
            protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
                return new MockUrlFilter();
            }

            @Override
            protected String getMimeType(final String filename, final DeferredFileOutputStream out) {
                return "text/plain";
            }

            @Override
            protected Extractor getExtractor(final String mimeType, final Map<String, Object> configMap) {
                return (in, p) -> new ExtractData("x");
            }

            @Override
            protected void updateDataConfig(final DataConfig config, final String sourceRef, final ObjectId toCommitId) {
                calls.add("save");
            }
        }.storeData(dataConfig, callback, params, new HashMap<>(), new HashMap<>());
    }

    // A later diff no longer lists a removed file, so prev_commit_id may not move past a deletion that failed.
    @Test
    public void test_storeData_failedDeletionIsRetriedByTheNextRun() throws Exception {
        final File dir = Files.createTempDirectory("fess-ds-git-src-").toFile();
        tempDirs.add(dir);
        final String firstCommit;
        try (Git git = Git.init().setInitialBranch("main").setDirectory(dir).call()) {
            firstCommit = addAndCommit(git, dir, Map.of("a.txt", "first"), "c1").name();
            git.rm().addFilepattern("a.txt").call();
            addAndCommit(git, dir, Map.of("b.txt", "second"), "c2");
        }
        final AtomicBoolean searchEngineDown = new AtomicBoolean(true);
        final List<String> deleted = new ArrayList<>();
        ComponentUtil.register(new SearchEngineClient(), "searchEngineClient");
        ComponentUtil.register(new IndexingHelper() {
            @Override
            public long deleteDocumentByUrl(final SearchEngineClient searchEngineClient, final String url) {
                if (searchEngineDown.get()) {
                    throw new IllegalStateException("delete failed");
                }
                deleted.add(url);
                return 1L;
            }
        }, "indexingHelper");
        final List<String> failureUrls = new ArrayList<>();
        final List<Throwable> failures = new ArrayList<>();
        registerFailureUrlRecorder(failureUrls, failures);
        final List<String> calls = new ArrayList<>();
        final DataStoreParams params = new DataStoreParams();
        params.put("uri", dir.getAbsolutePath());
        params.put("base_url", "https://example.com/blob/main/");
        params.put("prev_commit_id", firstCommit);

        newCursorDataStore(calls).storeData(new DataConfig(), newCommitCallback(calls, null), params, null, null);

        assertFalse("prev_commit_id is not saved", calls.contains("save"));
        assertEquals(List.of(dir.getAbsolutePath() + ":a.txt"), failureUrls);
        assertEquals("delete failed", failures.get(0).getMessage());

        searchEngineDown.set(false);
        newCursorDataStore(calls).storeData(new DataConfig(), newCommitCallback(calls, null), params, null, null);

        assertEquals(List.of("https://example.com/blob/main/a.txt"), deleted);
        assertTrue("prev_commit_id is saved once the document is deleted", calls.contains("save"));
    }

    private GitDataStore newCursorDataStore(final List<String> calls) {
        return new GitDataStore() {
            @Override
            protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
                return new MockUrlFilter();
            }

            @Override
            protected void processFile(final DataConfig config, final IndexUpdateCallback callback, final DataStoreParams paramMap,
                    final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Map<String, Object> configMap) {
                // no-op: only the order of commit and save matters here
            }

            @Override
            protected void updateDataConfig(final DataConfig config, final String sourceRef, final ObjectId toCommitId) {
                calls.add("save");
            }
        };
    }

    private IndexUpdateCallback newCommitCallback(final List<String> calls, final RuntimeException failure) {
        return new IndexUpdateCallback() {
            @Override
            public void store(final DataStoreParams paramMap, final Map<String, Object> dataMap) {
                // no-op
            }

            @Override
            public long getDocumentSize() {
                return 0L;
            }

            @Override
            public long getExecuteTime() {
                return 0L;
            }

            @Override
            public void commit() {
                calls.add("commit");
                if (failure != null) {
                    throw failure;
                }
            }
        };
    }

    private void runStore(final String handlerParameter, final DataStoreParams params, final List<Map<String, Object>> defaults) {
        ComponentUtil.register(new CrawlingInfoHelper() {
            @Override
            public Date getDocumentExpires(final CrawlingConfig config) {
                return new Date(System.currentTimeMillis() + 86400000L);
            }
        }, "crawlingInfoHelper");
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final DataConfig dataConfig = new DataConfig();
        dataConfig.setHandlerParameter(handlerParameter);
        dataConfig.setHandlerScript("url=url");
        dataConfig.setBoost(1.0f);

        new GitDataStore() {
            @Override
            protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
                return new MockUrlFilter();
            }

            @Override
            protected void processFile(final DataConfig config, final IndexUpdateCallback callback, final DataStoreParams paramMap,
                    final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Map<String, Object> configMap) {
                defaults.add(defaultDataMap);
            }

            @Override
            protected void updateDataConfig(final DataConfig config, final String sourceRef, final ObjectId toCommitId) {
                // no-op: there is no config index in this test
            }
        }.store(dataConfig, newCommitCallback(new ArrayList<>(), null), params);
    }

    // Fix #4: an unchanged uri/branch (prev_source_ref matches) keeps using prev_commit_id for an incremental diff.
    @Test
    public void test_storeData_incrementalWhenSourceUnchanged() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final String remotePath = repo[0];
        final String firstCommit = repo[1];

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", remotePath);
        params.put("prev_commit_id", firstCommit);
        params.put("prev_source_ref", remotePath + "#refs/heads/main" + GitDataStore.INDEX_FORMAT);
        final List<String> urlList = new ArrayList<>();
        newCollectingDataStore(urlList).storeData(null, null, params, null, null);

        assertTrue(urlList.contains("b.txt"));
        assertFalse(urlList.contains("a.txt"));
    }

    // Fix #4: a changed uri (prev_source_ref no longer matches) ignores the stale prev_commit_id and does a full reindex.
    @Test
    public void test_storeData_fullReindexWhenSourceChanged() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final String remotePath = repo[0];
        final String firstCommit = repo[1];

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", remotePath);
        params.put("prev_commit_id", firstCommit);
        params.put("prev_source_ref", "https://other.example.com/repo.git#refs/heads/main");
        final List<String> urlList = new ArrayList<>();
        newCollectingDataStore(urlList).storeData(null, null, params, null, null);

        assertTrue(urlList.contains("a.txt"));
        assertTrue(urlList.contains("b.txt"));
    }

    // Fix #4 (predicate): isSameSource trusts prev_commit_id only when the recorded source ref matches;
    // a blank recorded ref (pre-fix configs / manual prev_commit_id) is treated as a match for compatibility.
    @Test
    public void test_isSameSource() {
        final GitDataStore dataStore = new GitDataStore();
        assertTrue(dataStore.isSameSource(null, "uri#refs/heads/main"));
        assertTrue(dataStore.isSameSource("", "uri#refs/heads/main"));
        assertTrue(dataStore.isSameSource("  ", "uri#refs/heads/main"));
        assertTrue(dataStore.isSameSource("uri#refs/heads/main", "uri#refs/heads/main"));
        assertFalse(dataStore.isSameSource("uri#refs/heads/dev", "uri#refs/heads/main"));
        assertFalse(dataStore.isSameSource("other#refs/heads/main", "uri#refs/heads/main"));
    }

    // Fix #4 (write-back): the persisted prev_source_ref must be BYTE-IDENTICAL to the currentSourceRef the
    // read side (test_storeData_incrementalWhenSourceUnchanged hardcodes "<uri>#refs/heads/main") later compares
    // against; otherwise the two halves each pass their own tests while incremental detection silently breaks.
    // This also exercises the `if (dataConfig != null) updateDataConfig(...)` branch that the null-dataConfig
    // storeData tests skip entirely (DataConfigBhv is never touched because updateDataConfig is overridden).
    @Test
    public void test_storeData_persistedSourceRefMatchesReadSide() throws Exception {
        final String[] repo = createTwoCommitRepo();
        final String remotePath = repo[0];

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", remotePath);

        final AtomicReference<String> capturedSourceRef = new AtomicReference<>();
        final AtomicReference<ObjectId> capturedCommitId = new AtomicReference<>();
        final GitDataStore dataStore = new GitDataStore() {
            @Override
            protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
                return new MockUrlFilter();
            }

            @Override
            protected void processFile(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
                    final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Map<String, Object> configMap) {
                // no-op: this test only cares about the write-back of prev_source_ref.
            }

            @Override
            protected void updateDataConfig(final DataConfig dc, final String sourceRef, final ObjectId toCommitId) {
                capturedSourceRef.set(sourceRef);
                capturedCommitId.set(toCommitId);
            }
        };
        dataStore.storeData(new DataConfig(), newCommitCallback(new ArrayList<>(), null), params, null, null);

        assertEquals(remotePath + "#refs/heads/main" + GitDataStore.INDEX_FORMAT, capturedSourceRef.get());
        assertNotNull(capturedCommitId.get());
    }

    // Fix #4 (write-back): first-ever persist appends both prev_commit_id and prev_source_ref, preserving order.
    @Test
    public void test_buildHandlerParameter_appendsWhenAbsent() {
        final GitDataStore dataStore = new GitDataStore();
        final String handlerParameter = "uri=https://example.com/repo.git\n" + "base_url=https://example.com/repo/blob/main/";

        final String result = dataStore.buildHandlerParameter(handlerParameter, "abc123", "https://example.com/repo.git#refs/heads/main");

        assertEquals("uri=https://example.com/repo.git\n" + "base_url=https://example.com/repo/blob/main/\n" + "prev_commit_id=abc123\n"
                + "prev_source_ref=https://example.com/repo.git#refs/heads/main", result);
    }

    // Fix #4 (write-back): a repeat run updates existing prev_commit_id/prev_source_ref in place, never duplicating.
    @Test
    public void test_buildHandlerParameter_updatesInPlace() {
        final GitDataStore dataStore = new GitDataStore();
        final String handlerParameter = "uri=https://example.com/repo.git\n" + "prev_commit_id=OLD_COMMIT\n"
                + "prev_source_ref=https://example.com/repo.git#refs/heads/OLD";

        final String result =
                dataStore.buildHandlerParameter(handlerParameter, "NEW_COMMIT", "https://example.com/repo.git#refs/heads/main");

        assertEquals("uri=https://example.com/repo.git\n" + "prev_commit_id=NEW_COMMIT\n"
                + "prev_source_ref=https://example.com/repo.git#refs/heads/main", result);
        assertEquals(1L, result.lines().filter(l -> l.startsWith("prev_commit_id=")).count());
        assertEquals(1L, result.lines().filter(l -> l.startsWith("prev_source_ref=")).count());
    }

    // Fix #4 (write-back): the backward-compat upgrade path -- a pre-fix config has prev_commit_id but no
    // prev_source_ref -- must update prev_commit_id in place AND append prev_source_ref (no duplication).
    @Test
    public void test_buildHandlerParameter_mixedUpgrade() {
        final GitDataStore dataStore = new GitDataStore();
        final String handlerParameter = "uri=https://example.com/repo.git\n" + "prev_commit_id=OLD_COMMIT";

        final String result =
                dataStore.buildHandlerParameter(handlerParameter, "NEW_COMMIT", "https://example.com/repo.git#refs/heads/main");

        assertEquals("uri=https://example.com/repo.git\n" + "prev_commit_id=NEW_COMMIT\n"
                + "prev_source_ref=https://example.com/repo.git#refs/heads/main", result);
        assertEquals(1L, result.lines().filter(l -> l.startsWith("prev_commit_id=")).count());
    }

    // Fix #4 (write-back): the persisted string must round-trip back through DataConfig.getHandlerParameterMap()
    // (ParameterUtil.parse) with the embedded '#' preserved, so a later run reads back the exact source ref it
    // wrote and isSameSource returns true. A fresh DataConfig is used because setHandlerParameter does NOT reset
    // the lazily-cached handlerParameterMap.
    @Test
    public void test_buildHandlerParameter_roundTripsThroughDataConfig() {
        final GitDataStore dataStore = new GitDataStore();
        final String sourceRef = "https://github.com/codelibs/fess.git#refs/heads/main";
        final String handlerParameter = "uri=https://github.com/codelibs/fess.git";

        final String result = dataStore.buildHandlerParameter(handlerParameter, "abc123", sourceRef);

        final DataConfig dataConfig = new DataConfig();
        dataConfig.setHandlerParameter(result);
        final Map<String, String> parsed = dataConfig.getHandlerParameterMap();
        assertEquals("abc123", parsed.get("prev_commit_id"));
        assertEquals(sourceRef, parsed.get("prev_source_ref"));
        // The value read back is exactly what the read side compares against.
        assertTrue(dataStore.isSameSource(parsed.get("prev_source_ref"), sourceRef));
    }

    // Write-back must edit the RAW handlerParameter string and preserve every non-target line verbatim -- in
    // particular an encrypted value (password={cipher}...) must keep its stored form and never be rewritten in a
    // decrypted state. Pre-fix, the write-back rebuilt the string from the already-decrypted
    // getHandlerParameterMap(), which persisted the secret in cleartext to the config index on every crawl.
    @Test
    public void test_buildHandlerParameter_preservesEncryptedValueVerbatim() {
        final GitDataStore dataStore = new GitDataStore();
        final String handlerParameter =
                "uri=https://example.com/repo.git\nusername=alice\npassword={cipher}ABCDEF0123456789\nprev_commit_id=OLD_COMMIT";

        final String result =
                dataStore.buildHandlerParameter(handlerParameter, "NEW_COMMIT", "https://example.com/repo.git#refs/heads/main");

        // The encrypted secret and the other non-target lines are preserved exactly as stored.
        assertTrue(result.lines().anyMatch(l -> l.equals("password={cipher}ABCDEF0123456789")));
        assertTrue(result.lines().anyMatch(l -> l.equals("uri=https://example.com/repo.git")));
        assertTrue(result.lines().anyMatch(l -> l.equals("username=alice")));
        assertEquals(1L, result.lines().filter(l -> l.startsWith("password=")).count());
        // prev_commit_id updated in place, prev_source_ref appended; no duplication.
        assertEquals(1L, result.lines().filter(l -> l.startsWith("prev_commit_id=")).count());
        assertTrue(result.lines().anyMatch(l -> l.equals("prev_commit_id=NEW_COMMIT")));
        assertTrue(result.lines().anyMatch(l -> l.equals("prev_source_ref=https://example.com/repo.git#refs/heads/main")));
    }

    // Fix #2 (no regression): an explicitly configured commit_id/branch (non-HEAD) bypasses remote HEAD
    // resolution entirely and is returned unchanged, so the common non-default case behaves exactly as before.
    @Test
    public void test_resolveDefaultBranch_explicitCommitIdBypass() throws Exception {
        final GitDataStore dataStore = new GitDataStore();
        // The early return fires before fetchResult/repository are touched, so null args are safe here.
        assertEquals("refs/heads/dev", dataStore.resolveDefaultBranch(null, null, null, "refs/heads/dev"));
        assertEquals("v1.2.3", dataStore.resolveDefaultBranch(null, null, null, "v1.2.3"));
        assertEquals("0123456789abcdef0123456789abcdef01234567",
                dataStore.resolveDefaultBranch(null, null, null, "0123456789abcdef0123456789abcdef01234567"));
    }

    // Bug fix: the default commit_id is the literal string "HEAD", which JGit's FetchProcess treats as a
    // concrete branch name and validates against the advertised refs. Under protocol v2 the remote HEAD is
    // only advertised when JGit requests it (an unborn local HEAD), so a re-crawl of a persistent
    // repository_path (born local HEAD) fails with "Remote branch 'HEAD' not found in upstream origin".
    // resolveInitialBranch() maps the default HEAD/blank case to null (JGit's "use the default branch"
    // sentinel) while pinning an explicitly configured branch/tag unchanged.
    @Test
    public void test_resolveInitialBranch() {
        final GitDataStore dataStore = new GitDataStore();
        assertNull(dataStore.resolveInitialBranch("HEAD"));
        assertNull(dataStore.resolveInitialBranch(null));
        assertNull(dataStore.resolveInitialBranch(""));
        assertNull(dataStore.resolveInitialBranch("   "));
        assertEquals("main", dataStore.resolveInitialBranch("main"));
        assertEquals("refs/heads/dev", dataStore.resolveInitialBranch("refs/heads/dev"));
        assertEquals("v1.2.3", dataStore.resolveInitialBranch("v1.2.3"));
        // A full 40-char SHA is not a branch/tag name either, so JGit's validation would reject it on every
        // run ("Remote branch '<sha>' not found in upstream origin"). It maps to null for the same reason
        // HEAD does; resolveToCommitId() still resolves it locally afterwards.
        assertNull(dataStore.resolveInitialBranch("0123456789abcdef0123456789abcdef01234567"));
        assertNull(dataStore.resolveInitialBranch("0123456789ABCDEF0123456789ABCDEF01234567"));
        // Documented limitation: an abbreviated SHA is indistinguishable from a branch name here
        // (ObjectId.isId matches only the full form), so it is passed through like any other name.
        assertEquals("0123456", dataStore.resolveInitialBranch("0123456"));
    }

    // Bug fix (fallback): on a protocol-v2 re-crawl of a persistent repository_path the remote HEAD is not
    // advertised, so resolveDefaultBranch() falls back to the local HEAD's symref target (established by the
    // first crawl) instead of the literal "HEAD" -- keeping the resolved ref, and thus prev_source_ref,
    // stable across runs. A symbolic local HEAD resolves to its target branch.
    @Test
    public void test_resolveLocalHeadTarget_symbolicHead() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File repoDir = createLocalRepo("main", files);
        final GitDataStore dataStore = new GitDataStore();
        try (Git git = Git.open(repoDir)) {
            final Repository repo = git.getRepository();
            // A freshly-created repo's HEAD is the symbolic ref "ref: refs/heads/main".
            // No fetchResult/refSpec: the "still advertised?" verification is skipped and the symref target
            // is returned as-is.
            assertEquals("refs/heads/main", dataStore.resolveLocalHeadTarget(repo, null, null, "HEAD"));
        }
    }

    // Bug fix (fallback): when the local HEAD is detached (no symref, e.g. detached/anonymous history), there
    // is no branch name to recover, so resolveLocalHeadTarget() returns the configured commitId unchanged,
    // preserving the prior behavior.
    @Test
    public void test_resolveLocalHeadTarget_detachedHeadReturnsCommitId() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File repoDir = createLocalRepo("main", files);
        final GitDataStore dataStore = new GitDataStore();
        try (Git git = Git.open(repoDir)) {
            final Repository repo = git.getRepository();
            // Checking out a commit id (not a branch) detaches HEAD.
            final ObjectId head = repo.resolve("HEAD");
            git.checkout().setName(head.name()).call();
            assertFalse(repo.exactRef("HEAD").isSymbolic());
            assertEquals("HEAD", dataStore.resolveLocalHeadTarget(repo, null, null, "HEAD"));
        }
    }

    // Bug fix (end-to-end): a commit_id given as a full SHA must actually crawl. JGit validates the initial
    // branch as a branch/tag name, so passing a SHA through failed the fetch with "Remote branch '<sha>' not
    // found in upstream origin" on every run -- fresh clone included. resolveInitialBranch() now maps a full
    // SHA to null (the refspec fetches the branches regardless), and the SHA is resolved locally afterwards.
    @Test
    public void test_storeData_withRawShaCommitId() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File remote = createLocalRepo("main", files);
        final String firstSha;
        try (Git git = Git.open(remote)) {
            firstSha = git.getRepository().resolve("refs/heads/main").name();
            // A later commit the pinned SHA must NOT pick up, proving the SHA is what was crawled.
            final Map<String, String> second = new LinkedHashMap<>();
            second.put("b.txt", "b");
            addAndCommit(git, remote, second, "c2");
        }

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", remote.getAbsolutePath());
        params.put("commit_id", firstSha);

        final List<String> urlList = new ArrayList<>();
        newCollectingDataStore(urlList).storeData(null, null, params, null, null);

        assertTrue(urlList.contains("a.txt"));
        assertFalse(urlList.contains("b.txt"));
    }

    /** Creates a local repo on branch "main" whose first commit carries the tag "v1.0"; a second commit follows. */
    private File createTaggedRepo() throws Exception {
        final File dir = Files.createTempDirectory("fess-ds-git-tag-").toFile();
        tempDirs.add(dir);
        try (Git git = Git.init().setInitialBranch("main").setDirectory(dir).call()) {
            final Map<String, String> first = new LinkedHashMap<>();
            first.put("a.txt", "first");
            addAndCommit(git, dir, first, "c1");
            git.tag().setName("v1.0").setAnnotated(false).call();
            final Map<String, String> second = new LinkedHashMap<>();
            second.put("b.txt", "second");
            addAndCommit(git, dir, second, "c2");
        }
        return dir;
    }

    // A tag given as commit_id is not fetched by the default ref_specs (branches only). The checkout then fails
    // with JGit's bare "Ref v1.0 cannot be resolved"; the error must instead point at ref_specs.
    @Test
    public void test_storeData_tagCommitIdWithDefaultRefSpecsExplainsRefSpecs() throws Exception {
        final File remote = createTaggedRepo();

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", remote.getAbsolutePath());
        params.put("commit_id", "v1.0");

        final List<String> urlList = new ArrayList<>();
        try {
            newCollectingDataStore(urlList).storeData(null, null, params, null, null);
            fail("Expected DataStoreException");
        } catch (final DataStoreException e) {
            // storeData() wraps the failure; the actionable message is the cause's.
            final String message = e.getCause().getMessage();
            assertTrue(message, message.contains("v1.0"));
            assertTrue(message, message.contains("ref_specs"));
            assertTrue(message, message.contains("+refs/tags/*:refs/tags/*"));
        }
        assertTrue(urlList.isEmpty());
    }

    // The documented way to crawl a tag: add the tags refspec. The tag's commit (not the later branch tip) is crawled.
    @Test
    public void test_storeData_tagCommitIdWithTagRefSpec() throws Exception {
        final File remote = createTaggedRepo();

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", remote.getAbsolutePath());
        params.put("commit_id", "v1.0");
        params.put("ref_specs", "+refs/tags/*:refs/tags/*");

        final List<String> urlList = new ArrayList<>();
        newCollectingDataStore(urlList).storeData(null, null, params, null, null);

        assertTrue(urlList.contains("a.txt"));
        assertFalse(urlList.contains("b.txt"));
    }

    // A commit_id that exists nowhere still fails (the JGit fetch error is unchanged).
    @Test
    public void test_storeData_unknownCommitIdKeepsExistingFailure() throws Exception {
        final File remote = createTaggedRepo();

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", remote.getAbsolutePath());
        params.put("commit_id", "no-such-ref");

        try {
            newCollectingDataStore(new ArrayList<>()).storeData(null, null, params, null, null);
            fail("Expected an exception");
        } catch (final DataStoreException e) {
            assertTrue(e.getCause().getMessage(), e.getCause().getMessage().contains("no-such-ref"));
        }
    }

    // Bug fix (fallback wiring): exercises the headRef == null branch of resolveDefaultBranch using a REAL
    // FetchResult from a real fetch against a remote that genuinely advertises no HEAD (see
    // createRepoWithUnadvertisedHead) -- the same "HEAD absent from the advertisement" shape a protocol-v2
    // re-crawl produces. resolveDefaultBranch must then return the local HEAD's symref target
    // ("refs/heads/foo"), NOT the literal "HEAD" the pre-fix code returned -- so this fails if the fallback is
    // reverted to `return commitId`.
    @Test
    public void test_resolveDefaultBranch_fallsBackToLocalHeadWhenHeadNotAdvertised() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File remote = createRepoWithUnadvertisedHead("foo", files);

        final File localDir = Files.createTempDirectory("fess-ds-git-local-").toFile();
        tempDirs.add(localDir);
        final Repository local = FileRepositoryBuilder.create(new File(localDir, ".git"));
        local.create();
        try (Git git = new Git(local)) {
            final FetchResult fetchResult = git.fetch()
                    .setForceUpdate(true)
                    .setRemote(remote.getAbsolutePath())
                    .setRefSpecs(new RefSpec("+refs/heads/*:refs/heads/*"))
                    .call();
            // Not a synthetic stand-in: the remote really advertised no HEAD.
            assertNull(fetchResult.getAdvertisedRef("HEAD"));
            // The symref a previous crawl's linkLocalHead() would have established.
            local.updateRef(org.eclipse.jgit.lib.Constants.HEAD).link("refs/heads/foo");

            final GitDataStore dataStore = new GitDataStore();
            assertEquals("refs/heads/foo",
                    dataStore.resolveDefaultBranch(local, fetchResult, new RefSpec("+refs/heads/*:refs/heads/*"), "HEAD"));
        } finally {
            local.close();
        }
    }

    // The local HEAD is only a cache of what the remote's default branch was on the FIRST crawl. If that branch
    // is renamed/deleted upstream it is not pruned locally (the fetch sets no removeDeletedRefs) and still
    // resolves to its last-known commit, so trusting it would diff that commit against itself: zero documents
    // indexed, crawl reported successful. Verify the stale target is rejected with an actionable error instead.
    @Test
    public void test_resolveLocalHeadTarget_failsWhenTargetNoLongerAdvertised() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        // Remote advertises refs/heads/main (and no HEAD); the local HEAD still points at the old refs/heads/master.
        final File remote = createRepoWithUnadvertisedHead("main", files);

        final File localDir = Files.createTempDirectory("fess-ds-git-local-").toFile();
        tempDirs.add(localDir);
        final Repository local = FileRepositoryBuilder.create(new File(localDir, ".git"));
        local.create();
        try (Git git = new Git(local)) {
            final FetchResult fetchResult = git.fetch()
                    .setForceUpdate(true)
                    .setRemote(remote.getAbsolutePath())
                    .setRefSpecs(new RefSpec("+refs/heads/*:refs/heads/*"))
                    .call();
            local.updateRef(org.eclipse.jgit.lib.Constants.HEAD).link("refs/heads/master");

            final GitDataStore dataStore = new GitDataStore();
            try {
                dataStore.resolveLocalHeadTarget(local, fetchResult, new RefSpec("+refs/heads/*:refs/heads/*"), "HEAD");
                fail("Expected DataStoreException for a default branch that vanished upstream");
            } catch (final DataStoreException e) {
                assertTrue(e.getMessage().contains("refs/heads/master"));
            }
        } finally {
            local.close();
        }
    }

    // The "still advertised?" check must not fire when the refspec simply does not cover the local HEAD: with a
    // narrowed ref_specs the advertisement is filtered to that prefix, so a HEAD pointing outside it is
    // legitimately absent and must not be mistaken for a branch deleted upstream.
    @Test
    public void test_resolveLocalHeadTarget_narrowedRefSpecDoesNotFalselyFail() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File remote = createRepoWithUnadvertisedHead("main", files);

        final File localDir = Files.createTempDirectory("fess-ds-git-local-").toFile();
        tempDirs.add(localDir);
        final Repository local = FileRepositoryBuilder.create(new File(localDir, ".git"));
        local.create();
        try (Git git = new Git(local)) {
            final FetchResult fetchResult = git.fetch()
                    .setForceUpdate(true)
                    .setRemote(remote.getAbsolutePath())
                    .setRefSpecs(new RefSpec("+refs/heads/*:refs/heads/*"))
                    .call();
            local.updateRef(org.eclipse.jgit.lib.Constants.HEAD).link("refs/heads/other");

            // refs/heads/other is outside this refspec, so its absence proves nothing and must be tolerated.
            final GitDataStore dataStore = new GitDataStore();
            assertEquals("refs/heads/other",
                    dataStore.resolveLocalHeadTarget(local, fetchResult, new RefSpec("+refs/heads/main:refs/heads/main"), "HEAD"));
        } finally {
            local.close();
        }
    }

    // Bug fix (root cause, end-to-end): reproduces the reported failure hermetically. When the remote does not
    // advertise HEAD, JGit's FetchProcess.isInitialBranchMissing rejects the literal "HEAD" that the pre-fix
    // code passed to setInitialBranch, failing the fetch with the exact reported error ("Remote branch 'HEAD'
    // not found in upstream origin"). resolveInitialBranch() maps the default commit_id to null, selecting
    // JGit's "use the branch pointed to by HEAD" behavior, so the fetch succeeds and the crawl proceeds via
    // the local HEAD fallback. Reverting either half of the fix fails this test.
    @Test
    public void test_storeData_succeedsWhenRemoteDoesNotAdvertiseHead() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File remote = createRepoWithUnadvertisedHead("foo", files);

        // Model a persistent repository_path left by a previous crawl: the repo exists and its HEAD is already
        // linked to the branch that crawl resolved -- the state in which the reported failure occurred. HEAD is
        // linked explicitly rather than relying on JGit's default init branch, which init.defaultBranch can change.
        final File persistent = Files.createTempDirectory("fess-ds-git-nohead-persist-").toFile();
        tempDirs.add(persistent);
        final Repository seeded = FileRepositoryBuilder.create(new File(persistent, ".git"));
        seeded.create();
        seeded.updateRef(org.eclipse.jgit.lib.Constants.HEAD).link("refs/heads/foo");
        seeded.close();

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", remote.getAbsolutePath());
        params.put("repository_path", persistent.getAbsolutePath());

        final List<String> urlList = new ArrayList<>();
        newCollectingDataStore(urlList).storeData(null, null, params, null, null);

        assertTrue(urlList.contains("a.txt"));
    }

    // Bug fix (end-to-end): a re-crawl against a persistent repository_path (where the local HEAD is already
    // born) must succeed and stay incremental. This is the scenario that triggered the reported
    // "Remote branch 'HEAD' not found in upstream origin" crash. (This remote is an ordinary one, which the
    // local file:// transport does advertise a HEAD for, so this test guards the whole persistent re-crawl
    // flow -- including that the resolved ref / prev_source_ref stays stable so the second run is
    // incremental. The failure itself, which needs a remote that advertises no HEAD, is covered by
    // test_storeData_succeedsWhenRemoteDoesNotAdvertiseHead().)
    @Test
    public void test_storeData_persistentRepositoryRecrawl() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File remote = createLocalRepo("main", files);

        final File persistent = Files.createTempDirectory("fess-ds-git-persist-").toFile();
        tempDirs.add(persistent);

        // First crawl: fresh persistent repository_path (unborn local HEAD). Capture what gets persisted so
        // the second run can be driven exactly as Fess's write-back would drive it.
        final DataStoreParams firstParams = new DataStoreParams();
        firstParams.put("uri", remote.getAbsolutePath());
        firstParams.put("repository_path", persistent.getAbsolutePath());
        final List<String> firstUrls = new ArrayList<>();
        final AtomicReference<String> sourceRef = new AtomicReference<>();
        final AtomicReference<ObjectId> commitId = new AtomicReference<>();
        final GitDataStore firstRun = new GitDataStore() {
            @Override
            protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
                return new MockUrlFilter();
            }

            @Override
            protected void processFile(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
                    final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Map<String, Object> configMap) {
                firstUrls.add(((DiffEntry) configMap.get(DIFF_ENTRY)).getNewPath());
            }

            @Override
            protected void updateDataConfig(final DataConfig dc, final String ref, final ObjectId toCommitId) {
                sourceRef.set(ref);
                commitId.set(toCommitId);
            }
        };
        firstRun.storeData(new DataConfig(), newCommitCallback(new ArrayList<>(), null), firstParams, null, null);
        assertTrue(firstUrls.contains("a.txt"));
        assertNotNull(sourceRef.get());
        assertNotNull(commitId.get());

        // A new commit lands upstream between crawls.
        try (Git git = Git.open(remote)) {
            final Map<String, String> second = new LinkedHashMap<>();
            second.put("b.txt", "b");
            addAndCommit(git, remote, second, "c2");
        }

        // Second crawl: the persistent repository_path now has a born local HEAD -- the exact state that made
        // setInitialBranch("HEAD") throw. It must succeed and, because prev_source_ref matches, be incremental.
        final DataStoreParams secondParams = new DataStoreParams();
        secondParams.put("uri", remote.getAbsolutePath());
        secondParams.put("repository_path", persistent.getAbsolutePath());
        secondParams.put("prev_commit_id", commitId.get().name());
        secondParams.put("prev_source_ref", sourceRef.get());
        final List<String> secondUrls = new ArrayList<>();
        newCollectingDataStore(secondUrls).storeData(null, null, secondParams, null, null);

        assertTrue(secondUrls.contains("b.txt"));
        assertFalse(secondUrls.contains("a.txt"));
    }

    // Bug fix (initial-branch wiring): proves storeData() passes resolveInitialBranch()'s result -- not the raw
    // commit_id -- to FetchCommand.setInitialBranch(). resolveInitialBranch is overridden to return a branch
    // that does not exist on the remote, so JGit's isInitialBranchMissing check fails the fetch with that exact
    // name. If storeData instead passed the literal commit_id "HEAD" (the pre-fix behavior), the local
    // transport would advertise HEAD and the crawl would succeed -- so this fails if the wiring is reverted.
    @Test
    public void test_storeData_usesResolvedInitialBranchForFetch() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File remote = createLocalRepo("main", files);

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", remote.getAbsolutePath());
        final GitDataStore dataStore = new GitDataStore() {
            @Override
            protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
                return new MockUrlFilter();
            }

            @Override
            protected String resolveInitialBranch(final String commitId) {
                return "does-not-exist-branch";
            }
        };
        try {
            dataStore.storeData(null, null, params, null, null);
            fail("Expected DataStoreException");
        } catch (final DataStoreException e) {
            boolean found = false;
            for (Throwable t = e; t != null; t = t.getCause()) {
                if (t.getMessage() != null && t.getMessage().contains("does-not-exist-branch")) {
                    found = true;
                    break;
                }
            }
            assertTrue("Expected the fetch to fail on the missing initial branch, but got: " + e, found);
        }
    }

    // Fix #11: for a brand-new (not-yet-existing) repository_path, the advisory lock must be acquired BEFORE
    // any repository creation happens (repository.create() writes HEAD/config/description/refs/objects
    // non-atomically). Before this fix, createConfigMap() (called before lockRepositoryPath()) would already
    // have fully initialized the on-disk repo by the time the lock was even attempted -- meaning the very
    // first concurrent use of a brand-new repository_path by two overlapping crawls was NOT protected by the
    // lock at all. This is verified deterministically (no real thread race, which would be flaky) by
    // instrumenting lockRepositoryPath() to record whether .git already exists at the moment it is called.
    @Test
    public void test_storeData_locksBeforeRepositoryCreate() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File remote = createLocalRepo("main", files);

        final File persistentParent = Files.createTempDirectory("fess-ds-git-persist-").toFile();
        tempDirs.add(persistentParent);
        final File persistent = new File(persistentParent, "brand-new-repo"); // does not exist at all yet

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", remote.getAbsolutePath());
        params.put("repository_path", persistent.getAbsolutePath());

        final List<String> urlList = new ArrayList<>();
        final AtomicReference<Boolean> gitDirExistedAtLockTime = new AtomicReference<>();
        final GitDataStore dataStore = new GitDataStore() {
            @Override
            protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
                return new MockUrlFilter();
            }

            @Override
            protected void processFile(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
                    final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Map<String, Object> configMap) {
                urlList.add(((DiffEntry) configMap.get(DIFF_ENTRY)).getNewPath());
            }

            @Override
            protected void lockRepositoryPath(final File repositoryPath, final Map<String, Object> configMap) {
                gitDirExistedAtLockTime.set(new File(repositoryPath, ".git").exists());
                super.lockRepositoryPath(repositoryPath, configMap);
            }
        };
        dataStore.storeData(null, null, params, null, null);

        assertNotNull(gitDirExistedAtLockTime.get());
        assertFalse(gitDirExistedAtLockTime.get());
        assertTrue(urlList.contains("a.txt"));
    }

    // Fix #11 (regression guard): getUrlFilter() is resolved BEFORE the advisory lock is acquired specifically
    // so that a getUrlFilter() failure (e.g. ComponentNotFoundException, or CrawlerSystemException from
    // UrlFilterImpl#init) can never leave the lock held. A lock leaked here would never be released (nothing
    // in storeData's try/finally runs, since the failure happens before either exists), blocking every future
    // crawl of this repository_path until JVM restart -- exactly the repeated-crawl-failure class this PR
    // exists to eliminate. Proven by making getUrlFilter() throw and then confirming the marker lock is still
    // independently acquirable immediately afterward.
    @Test
    public void test_storeData_getUrlFilterFailureDoesNotLeakLock() throws Exception {
        final File persistent = Files.createTempDirectory("fess-ds-git-persist-").toFile();
        tempDirs.add(persistent);

        final DataStoreParams params = new DataStoreParams();
        params.put("uri", "https://example.invalid/repo.git"); // never reached
        params.put("repository_path", persistent.getAbsolutePath());

        final GitDataStore dataStore = new GitDataStore() {
            @Override
            protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
                throw new RuntimeException("simulated getUrlFilter failure");
            }
        };

        try {
            dataStore.storeData(null, null, params, null, null);
            fail("Expected RuntimeException");
        } catch (final RuntimeException e) {
            assertEquals("simulated getUrlFilter failure", e.getMessage());
        }

        final File marker = new File(persistent, ".fess-ds-git.lock");
        try (FileChannel channel = FileChannel.open(marker.toPath(), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                FileLock lock = channel.tryLock()) {
            // Non-null proves the lock was never acquired (and thus never leaked) by the failed storeData call.
            assertNotNull(lock);
        }
    }

    // Fix #10: JGit's own TransportException embeds the target URI in its message with only the PASSWORD
    // stripped (via URIish#setPass(null)) -- the USERNAME (e.g. a PAT-style credential used as username) is
    // left in. storeData's top-level catch must not let that raw message become the DataStoreException's own
    // message, since it feeds logs/error reporting.
    @Test
    public void test_storeData_fetchFailureMessageDoesNotLeakCredential() {
        final DataStoreParams params = new DataStoreParams();
        // Port 1 is a reserved/unassigned port that refuses connections immediately (no timeout wait).
        params.put("uri", "https://leakyuser:leakysecret@127.0.0.1:1/nonexistent.git");
        final List<String> urlList = new ArrayList<>();
        try {
            newCollectingDataStore(urlList).storeData(null, null, params, null, null);
            fail("Expected DataStoreException");
        } catch (final DataStoreException e) {
            final String msg = e.getMessage();
            assertFalse(msg != null && msg.contains("leakyuser"));
            assertFalse(msg != null && msg.contains("leakysecret"));
            // The wrapped cause is what log4j2 prints as "Caused by:" and what failureUrlService persists, so
            // its message must be scrubbed too. JGit's TransportException embeds the username (only the password
            // is stripped) in its own getMessage(), so a raw cause here would still leak "leakyuser".
            final Throwable cause = e.getCause();
            assertNotNull(cause);
            final String causeMsg = cause.getMessage();
            assertFalse(causeMsg != null && causeMsg.contains("leakyuser"));
            assertFalse(causeMsg != null && causeMsg.contains("leakysecret"));
        }
    }

    // Fix #9: when the remote's advertised HEAD is NOT symbolic (some transports/servers don't advertise the
    // git symref capability for HEAD), JGit's own CloneCommand#findBranchToCheckout still identifies a proper
    // branch name by scanning refs/heads/* for one whose objectId matches HEAD's objectId, falling back to a
    // bare SHA only if nothing matches. resolveDefaultBranch must replicate that scan instead of immediately
    // returning the raw SHA -- a raw SHA in prev_source_ref would make isSameSource() flip-flop across runs
    // with no actual branch/uri change (since the SHA moves as the branch advances).
    @Test
    public void test_findAdvertisedBranchByObjectId_matchesRefsHeads() throws Exception {
        final GitDataStore dataStore = new GitDataStore();
        final ObjectId targetId = ObjectId.fromString("0123456789abcdef0123456789abcdef01234567");
        final ObjectId otherId = ObjectId.fromString("fedcba9876543210fedcba9876543210fedcba98");
        final List<Ref> advertisedRefs = new ArrayList<>();
        advertisedRefs.add(new FakeRef("refs/heads/develop", otherId));
        advertisedRefs.add(new FakeRef("refs/heads/main", targetId));
        advertisedRefs.add(new FakeRef("refs/tags/v1.0", targetId)); // a tag must NOT be treated as a branch

        final String result = dataStore.findAdvertisedBranchByObjectId(advertisedRefs, targetId);

        assertEquals("refs/heads/main", result);
    }

    @Test
    public void test_findAdvertisedBranchByObjectId_noMatchReturnsNull() throws Exception {
        final GitDataStore dataStore = new GitDataStore();
        final ObjectId targetId = ObjectId.fromString("0123456789abcdef0123456789abcdef01234567");
        final ObjectId otherId = ObjectId.fromString("fedcba9876543210fedcba9876543210fedcba98");
        final List<Ref> advertisedRefs = new ArrayList<>();
        advertisedRefs.add(new FakeRef("refs/heads/develop", otherId));

        // Nothing under refs/heads/ matches the (detached/anonymous) target -- there is genuinely no branch
        // name to report, so the caller must fall back to the raw SHA.
        assertNull(dataStore.findAdvertisedBranchByObjectId(advertisedRefs, targetId));
    }

    @Test
    public void test_findAdvertisedBranchByObjectId_nullHeadIdReturnsNull() throws Exception {
        final GitDataStore dataStore = new GitDataStore();
        final List<Ref> advertisedRefs = new ArrayList<>();
        advertisedRefs.add(new FakeRef("refs/heads/main", ObjectId.fromString("0123456789abcdef0123456789abcdef01234567")));

        assertNull(dataStore.findAdvertisedBranchByObjectId(advertisedRefs, null));
    }

    /** Minimal {@link Ref} test double: only getName()/getObjectId() are exercised by the code under test. */
    private static final class FakeRef implements Ref {
        private final String name;
        private final ObjectId objectId;

        FakeRef(final String name, final ObjectId objectId) {
            this.name = name;
            this.objectId = objectId;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public boolean isSymbolic() {
            return false;
        }

        @Override
        public Ref getLeaf() {
            return this;
        }

        @Override
        public Ref getTarget() {
            return this;
        }

        @Override
        public ObjectId getObjectId() {
            return objectId;
        }

        @Override
        public ObjectId getPeeledObjectId() {
            return null;
        }

        @Override
        public boolean isPeeled() {
            return false;
        }

        @Override
        public Storage getStorage() {
            return Storage.LOOSE;
        }
    }

    // Fix #8: a blank base_url must emit a WARN so operators know indexed URLs will be empty and delete/rename
    // tracking is skipped.
    @Test
    public void test_storeData_warnsWhenBaseUrlBlank() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "a");
        final File remote = createLocalRepo("main", files);

        final String loggerName = GitDataStore.class.getName();
        final LoggerContext ctx = (LoggerContext) org.apache.logging.log4j.LogManager.getContext(false);
        final Configuration cfg = ctx.getConfiguration();
        final LoggerConfig loggerCfg = cfg.getLoggerConfig(loggerName);
        final Level originalLevel = loggerCfg.getLevel();
        final List<LogEvent> captured = new ArrayList<>();
        final AbstractAppender listAppender =
                new AbstractAppender("git-ds-test-appender", null, PatternLayout.createDefaultLayout(), true, Property.EMPTY_ARRAY) {
                    @Override
                    public void append(final LogEvent event) {
                        if (event.getLevel().isMoreSpecificThan(Level.WARN)) {
                            captured.add(event.toImmutable());
                        }
                    }
                };
        listAppender.start();
        loggerCfg.addAppender(listAppender, Level.WARN, null);
        loggerCfg.setLevel(Level.WARN);
        ctx.updateLoggers();
        try {
            final DataStoreParams params = new DataStoreParams();
            params.put("uri", remote.getAbsolutePath());
            // base_url intentionally omitted so it is blank.
            final List<String> urlList = new ArrayList<>();
            newCollectingDataStore(urlList).storeData(null, null, params, null, null);

            final long warnCount = captured.stream()
                    .filter(e -> loggerName.equals(e.getLoggerName()))
                    .filter(e -> Level.WARN.equals(e.getLevel()))
                    .filter(e -> {
                        final String msg = e.getMessage().getFormattedMessage();
                        return msg != null && msg.contains("base_url is blank");
                    })
                    .count();
            assertEquals(1L, warnCount);
        } finally {
            loggerCfg.removeAppender("git-ds-test-appender");
            loggerCfg.setLevel(originalLevel);
            ctx.updateLoggers();
            listAppender.stop();
        }
    }

    // Fix #5: getRevCommit closes the RevWalk internally; author/committer/timestamp must remain readable afterward.
    @Test
    public void test_getRevCommit_readableAfterWalkClosed() throws Exception {
        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "content");
        final File repoDir = createLocalRepo("main", files);
        final GitDataStore dataStore = new GitDataStore();
        try (Git git = Git.open(repoDir)) {
            final Map<String, Object> configMap = new HashMap<>();
            configMap.put("git", git);
            configMap.put("current_commit_id", git.getRepository().resolve("refs/heads/main"));
            final RevCommit commit = dataStore.getRevCommit(configMap, "a.txt");
            assertNotNull(commit.getAuthorIdent());
            assertEquals("Test Author", commit.getAuthorIdent().getName());
            assertEquals("Test Committer", commit.getCommitterIdent().getName());
            assertTrue(commit.getCommitTime() > 0);
        }
    }

    // Fix #6: credentials embedded in a Git URI must be redacted before logging. redactUrl() must be
    // fail-CLOSED: java.net.URI is a strict RFC-3986 parser that throws on very common real-world Git
    // credential syntax (scp-style user@host:path, unescaped '@'/'/' in passwords), and the old
    // implementation returned the RAW url unchanged whenever that parser choked -- i.e. it failed OPEN.
    @Test
    public void test_redactUrl() {
        final GitDataStore dataStore = new GitDataStore();
        // Normal case: URI authority with user:password -- must already work (regression check).
        assertEquals("https://github.com/codelibs/fess.git", dataStore.redactUrl("https://user:token@github.com/codelibs/fess.git"));

        // scp-style remotes DO carry a credential-bearing user, and it must not survive redaction, even
        // though java.net.URI cannot parse this syntax at all.
        final String scpRedacted = dataStore.redactUrl("tokenuser@gitlab.example.com:group/project.git");
        assertFalse(scpRedacted.contains("tokenuser"));
        assertEquals("gitlab.example.com:group/project.git", scpRedacted);

        // A password containing an unescaped '@' is valid in real-world Git credentials but is illegal
        // per strict RFC-3986 userinfo syntax.
        final String atInPassword = dataStore.redactUrl("https://user:p@ssw0rd@host/repo.git");
        assertFalse(atInPassword.contains("p@ssw0rd"));
        assertFalse(atInPassword.contains("ssw0rd"));

        // A password containing an unescaped '/' likewise breaks strict URI parsing.
        final String slashInPassword = dataStore.redactUrl("https://user:p/ssw0rd@host/repo.git");
        assertFalse(slashInPassword.contains("p/ssw0rd"));
        assertFalse(slashInPassword.contains("ssw0rd"));

        // No credentials at all: must be returned unchanged (no regression).
        assertEquals("https://github.com/codelibs/fess.git", dataStore.redactUrl("https://github.com/codelibs/fess.git"));

        // A conventional non-secret scp-style user (e.g. "git") is still stripped -- redactUrl cannot tell
        // it apart from a credential-bearing user, and stripping it is harmless for a log/index value.
        assertEquals("github.com:codelibs/fess.git", dataStore.redactUrl("git@github.com:codelibs/fess.git"));

        // Blank/null input must be returned unchanged without throwing.
        assertEquals("", dataStore.redactUrl(""));
        assertNull(dataStore.redactUrl(null));

        // Bug fix (post-review): an uppercase/mixed-case scheme (e.g. "HTTPS://") makes JGit's URIish fail
        // its normal FULL_URI parse (its internal SCHEME_P regex is lowercase-only) and silently fall through
        // to the lenient LOCAL_FILE catch-all, which treats the entire input as an opaque local path --
        // scheme/host/user/pass all come back null. Neither existing branch fires on that, so without a fix
        // the raw, credential-bearing url would be returned completely unredacted.
        final String upperScheme = dataStore.redactUrl("HTTPS://user:pass@Host/Repo.Git");
        assertFalse(upperScheme.contains("pass"));

        final String mixedScheme = dataStore.redactUrl("Https://user:token@host/repo.git");
        assertFalse(mixedScheme.contains("token"));

        // No credentials to strip: an uppercase-scheme url with no user-info must still come back essentially
        // unchanged (not corrupted/emptied) even though it is routed through maskConservatively().
        assertEquals("HTTPS://github.com/codelibs/fess.git", dataStore.redactUrl("HTTPS://github.com/codelibs/fess.git"));

        // A genuine schemeless local filesystem path containing a literal '@' (e.g. in a directory name) has
        // no scheme:// prefix at all, so it must NOT be routed through maskConservatively() and must come
        // back completely unchanged -- there is no credential here to strip.
        assertEquals("/home/user@company/repos/x.git", dataStore.redactUrl("/home/user@company/repos/x.git"));
    }

    // Fix #10 (helper): redactCredentials scrubs a scheme://userinfo@ embedded anywhere in free-form text (e.g.
    // a JGit exception message), leaving the scheme and the rest of the text intact; text with no embedded URL
    // is returned unchanged.
    @Test
    public void test_redactCredentials() {
        final GitDataStore dataStore = new GitDataStore();

        // Username-only userinfo embedded mid-message (JGit strips the password but leaves the username).
        assertEquals("https://127.0.0.1:1/nonexistent.git: Connection refused",
                dataStore.redactCredentials("https://leakyuser@127.0.0.1:1/nonexistent.git: Connection refused"));

        // Userinfo embedded with text BEFORE the URL: only the userinfo is stripped, surrounding text is kept.
        assertEquals("failed to fetch https://host/repo.git for crawl",
                dataStore.redactCredentials("failed to fetch https://tokenuser@host/repo.git for crawl"));

        // Full user:pass userinfo embedded mid-message.
        assertEquals("https://host/repo.git: auth failed", dataStore.redactCredentials("https://user:pass@host/repo.git: auth failed"));

        // No embedded URL at all: returned completely unchanged.
        assertEquals("plain error message with no url", dataStore.redactCredentials("plain error message with no url"));

        // Blank/null returned unchanged without throwing.
        assertEquals("", dataStore.redactCredentials(""));
        assertNull(dataStore.redactCredentials(null));
    }

    // Fix #10 (helper): redactCredentialsInChain scrubs credentials from EVERY level of a cause chain (this is
    // what log4j2 prints as "Caused by:" and what failureUrlService persists), returns the SAME instance when
    // nothing needs redaction, and passes null through.
    @Test
    public void test_redactCredentialsInChain() {
        final GitDataStore dataStore = new GitDataStore();

        // Both levels carry an embedded credential; both must be scrubbed.
        final Throwable leaky = new RuntimeException("outer https://leakyuser:leakysecret@host/repo.git: boom",
                new IllegalStateException("inner https://leakyuser@host2/other.git: nope"));
        final Throwable sanitized = dataStore.redactCredentialsInChain(leaky);
        assertFalse(sanitized.getMessage().contains("leakyuser"));
        assertFalse(sanitized.getMessage().contains("leakysecret"));
        assertNotNull(sanitized.getCause());
        assertFalse(sanitized.getCause().getMessage().contains("leakyuser"));
        assertFalse(sanitized.getCause().getMessage().contains("leakysecret"));
        // The replacement message embeds the original class name so logs still show the error type.
        assertTrue(sanitized.getMessage().contains("java.lang.RuntimeException"));
        // The original chain is left untouched (a sanitized copy is returned, not an in-place mutation).
        assertTrue(leaky.getMessage().contains("leakyuser"));

        // A leak only in the deeper cause must still be scrubbed, and the wrapper is rebuilt (different instance).
        final Throwable cleanOuterLeakyInner =
                new RuntimeException("clean outer message", new IllegalStateException("inner https://leakyuser@host/r.git: x"));
        final Throwable sanitized2 = dataStore.redactCredentialsInChain(cleanOuterLeakyInner);
        assertTrue(sanitized2 != cleanOuterLeakyInner);
        assertFalse(sanitized2.getCause().getMessage().contains("leakyuser"));

        // A chain with no embedded credentials anywhere is returned as the SAME instance (no pointless wrapping).
        final Throwable clean = new RuntimeException("no url here", new IllegalStateException("still nothing"));
        assertSame(clean, dataStore.redactCredentialsInChain(clean));

        // Null passes through.
        assertNull(dataStore.redactCredentialsInChain(null));
    }

    // Fix #6 (residual): the "uri" placed into resultMap is DEBUG-logged and available to the script
    // mapping (so it can be indexed), therefore it must have any embedded credentials stripped. The raw
    // credential-bearing uri kept in configMap (used earlier by git fetch/checkout) must stay untouched.
    @Test
    public void test_processFile_redactsUriInResultMap() throws Exception {
        final String credentialUri = "https://user:token@github.com/codelibs/fess.git";
        final AtomicReference<Map<String, Object>> capturedResultMap = new AtomicReference<>();
        final DataStoreParams paramMap = new DataStoreParams();

        final Map<String, Object> configMap = runProcessFileCapturingResultMap(credentialUri, paramMap, capturedResultMap);

        final Map<String, Object> resultMap = capturedResultMap.get();
        assertNotNull(resultMap);
        // The logged/indexed uri has its user:token@ credentials stripped, keeping host and path.
        assertEquals("https://github.com/codelibs/fess.git", resultMap.get("uri"));
        assertFalse(resultMap.get("uri").toString().contains("token"));
        // The raw uri that git fetch/checkout rely on is left untouched in configMap.
        assertEquals(credentialUri, configMap.get("uri"));
    }

    // Fix #7: username/password passed as data-store params must be stripped from resultMap so they are
    // never surfaced to the script mapping / indexed document (defense-in-depth alongside uri redaction).
    @Test
    public void test_processFile_stripsCredentialsFromResultMap() throws Exception {
        final String uri = "https://github.com/codelibs/fess.git";
        final AtomicReference<Map<String, Object>> capturedResultMap = new AtomicReference<>();
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("username", "alice");
        paramMap.put("password", "s3cr3t-token");

        runProcessFileCapturingResultMap(uri, paramMap, capturedResultMap);

        final Map<String, Object> resultMap = capturedResultMap.get();
        assertNotNull(resultMap);
        // The credential keys themselves must be absent.
        assertFalse(resultMap.containsKey("username"));
        assertFalse(resultMap.containsKey("password"));
        // And neither credential value must leak in under any other key.
        assertFalse(resultMap.values().stream().anyMatch(v -> "alice".equals(v)));
        assertFalse(resultMap.values().stream().anyMatch(v -> "s3cr3t-token".equals(v)));
    }

    @Test
    public void test_processFile_keepsAFileWhoseTextCannotBeExtracted() throws Exception {
        final AtomicReference<Map<String, Object>> capturedResultMap = new AtomicReference<>();

        runProcessFile("https://github.com/codelibs/fess.git", new DataStoreParams(), capturedResultMap, new HashMap<>(), null,
                (in, params) -> {
                    throw new ExtractException("broken file");
                });

        final Map<String, Object> resultMap = capturedResultMap.get();
        assertNotNull(resultMap);
        assertEquals("", resultMap.get("content"));
        assertEquals("a.txt", resultMap.get("path"));
    }

    @Test
    public void test_processFile_logsTheFailureUrlOfAFailedFileAndNoneOfItsValues() throws Exception {
        for (final RuntimeException failure : new RuntimeException[] { new IllegalStateException("rejected"),
                new CrawlingAccessException("not accessible") }) {
            final List<String> failureUrls = new ArrayList<>();
            registerFailureUrlRecorder(failureUrls, new ArrayList<>());
            final Map<String, Object> defaultDataMap = new HashMap<>();
            defaultDataMap.put("content", "SECRET-MARKER");

            final List<LogEvent> warnings = runProcessFileFailing("https://github.com/codelibs/fess.git", failure, defaultDataMap);

            assertEquals(1, failureUrls.size());
            assertEquals("https://github.com/codelibs/fess.git:a.txt", failureUrls.get(0));
            assertEquals(1, warnings.size());
            assertEquals("Crawling Access Exception at : https://github.com/codelibs/fess.git:a.txt",
                    warnings.get(0).getMessage().getFormattedMessage());
            assertTrue(warnings.get(0).getThrown() == failure);
        }
    }

    @Test
    public void test_processFile_storesNoFailureUrlForARecordedRejection() throws Exception {
        // the message needs a redaction, so the copy that is logged and stored is no longer this exception
        final String message = "failed to parse [ftp://appuser@files.example.com/a]";
        for (final boolean recorded : new boolean[] { true, false }) {
            final List<String> failureUrls = new ArrayList<>();
            final List<Throwable> throwables = new ArrayList<>();
            registerFailureUrlRecorder(failureUrls, throwables);

            final List<LogEvent> warnings = runProcessFileFailing("https://github.com/codelibs/fess.git",
                    new RejectionException(message, recorded), new HashMap<>());

            assertEquals(recorded ? 0 : 1, failureUrls.size());
            assertEquals(1, warnings.size());
            assertFalse(warnings.get(0).getThrown().getMessage().contains("appuser"));
            assertFalse(throwables.stream().anyMatch(t -> t.getMessage().contains("appuser")));
        }
    }

    /** Stands in for the exception of fess that tells whether the failure URLs of rejected documents are stored. */
    public static class RejectionException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private final boolean recorded;

        public RejectionException(final String message, final boolean recorded) {
            super(message);
            this.recorded = recorded;
        }

        public boolean isRecorded() {
            return recorded;
        }
    }

    /** Registers a FailureUrlService that only remembers the URLs and throwables it is asked to store. */
    private void registerFailureUrlRecorder(final List<String> urls, final List<Throwable> throwables) {
        ComponentUtil.register(new FailureUrlService() {
            @Override
            public FailureUrl store(final CrawlingConfig crawlingConfig, final String errorName, final String url, final Throwable e) {
                urls.add(url);
                throwables.add(e);
                return null;
            }
        }, FailureUrlService.class.getCanonicalName());
    }

    /** Drives processFile with a callback that throws the failure, and returns the warnings the data store logged. */
    private List<LogEvent> runProcessFileFailing(final String uri, final RuntimeException failure, final Map<String, Object> defaultDataMap)
            throws Exception {
        final List<LogEvent> events = new ArrayList<>();
        final AbstractAppender appender = new AbstractAppender("warnCapture", null, null, true, Property.EMPTY_ARRAY) {
            @Override
            public void append(final LogEvent event) {
                if (event.getLevel().isMoreSpecificThan(Level.WARN)) {
                    events.add(event.toImmutable());
                }
            }
        };
        appender.start();
        final org.apache.logging.log4j.core.Logger coreLogger =
                (org.apache.logging.log4j.core.Logger) org.apache.logging.log4j.LogManager.getLogger(GitDataStore.class);
        final Level originalLevel = coreLogger.getLevel();
        coreLogger.addAppender(appender);
        coreLogger.setLevel(Level.WARN);
        try {
            runProcessFile(uri, new DataStoreParams(), new AtomicReference<>(), defaultDataMap, failure);
        } finally {
            coreLogger.setLevel(originalLevel);
            coreLogger.removeAppender(appender);
            appender.stop();
        }
        return events;
    }

    /**
     * Drives {@link GitDataStore#processFile} against a fresh single-file local repository, capturing the
     * {@code resultMap} handed to {@code convertValue}. The credential-bearing {@code uri} is deliberately
     * decoupled from the local repository backing REPOSITORY/DIFF_ENTRY, exactly as in production (the uri
     * string and the temp clone are separate objects); driving through {@code storeData} would instead force
     * the fetch uri to equal the resultMap uri. Returns the {@code configMap} so callers can assert the raw
     * uri kept for git fetch/checkout was left untouched.
     */
    private Map<String, Object> runProcessFileCapturingResultMap(final String uri, final DataStoreParams paramMap,
            final AtomicReference<Map<String, Object>> capturedResultMap) throws Exception {
        return runProcessFile(uri, paramMap, capturedResultMap, new HashMap<>(), null);
    }

    private Map<String, Object> runProcessFile(final String uri, final DataStoreParams paramMap,
            final AtomicReference<Map<String, Object>> capturedResultMap, final Map<String, Object> defaultDataMap,
            final RuntimeException storeFailure) throws Exception {
        return runProcessFile(uri, paramMap, capturedResultMap, defaultDataMap, storeFailure,
                (in, params) -> new ExtractData("dummy content"));
    }

    private Map<String, Object> runProcessFile(final String uri, final DataStoreParams paramMap,
            final AtomicReference<Map<String, Object>> capturedResultMap, final Map<String, Object> defaultDataMap,
            final RuntimeException storeFailure, final Extractor fileExtractor) throws Exception {
        // The real processFile pipeline uses CrawlerStatsHelper (which in turn uses SystemHelper); register
        // initialized instances so it can run inside this unit-test container.
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");

        final Map<String, String> files = new LinkedHashMap<>();
        files.put("a.txt", "hello world");
        final File repoDir = createLocalRepo("main", files);

        try (Git git = Git.open(repoDir)) {
            final Repository repository = git.getRepository();
            final ObjectId head = repository.resolve("refs/heads/main");

            final DiffEntry addEntry;
            try (DiffFormatter diffFormatter = new DiffFormatter(null)) {
                diffFormatter.setRepository(repository);
                // fromCommitId == null diffs against the empty tree, so every committed file appears as ADD.
                addEntry = diffFormatter.scan(null, head).get(0);
            }

            final Map<String, Object> configMap = new HashMap<>();
            configMap.put("uri", uri);
            configMap.put("diff_entry", addEntry);
            configMap.put("repository", repository);
            configMap.put("git", git);
            configMap.put("current_commit_id", head);
            configMap.put("max_size", 10000000L);
            configMap.put("cache_threshold", 1000000);
            configMap.put("read_interval", 0L);

            final GitDataStore dataStore = new GitDataStore() {
                @Override
                protected String getMimeType(final String filename, final DeferredFileOutputStream out) {
                    return "text/plain";
                }

                @Override
                protected Extractor getExtractor(final String mimeType, final Map<String, Object> configMap) {
                    return fileExtractor;
                }

                @Override
                protected Object convertValue(final String scriptType, final String template, final Map<String, Object> resultMap) {
                    capturedResultMap.set(resultMap);
                    return null;
                }
            };

            final IndexUpdateCallback callback = new IndexUpdateCallback() {
                @Override
                public void store(final DataStoreParams paramMap, final Map<String, Object> dataMap) {
                    if (storeFailure != null) {
                        throw storeFailure;
                    }
                }

                @Override
                public long getExecuteTime() {
                    return 0;
                }

                @Override
                public long getDocumentSize() {
                    return 0;
                }

                @Override
                public void commit() {
                    // no-op
                }
            };

            final Map<String, String> scriptMap = new HashMap<>();
            scriptMap.put("url", "url"); // one entry so convertValue is invoked with the resultMap

            dataStore.processFile(null, callback, paramMap, scriptMap, defaultDataMap, configMap);
            return configMap;
        }
    }

    @Test
    public void test_getFileName() {
        GitDataStore dataStore = new GitDataStore();

        // Test with path containing directories
        assertEquals("file.txt", dataStore.getFileName("path/to/file.txt"));
        assertEquals("file.txt", dataStore.getFileName("a/b/c/file.txt"));

        // Test with path without directories
        assertEquals("file.txt", dataStore.getFileName("file.txt"));

        // Test with empty string
        assertEquals("", dataStore.getFileName(""));

        // Test with path ending with slash
        assertEquals("", dataStore.getFileName("path/to/"));
    }

    @Test
    public void test_getUrl_withBaseUrl() {
        GitDataStore dataStore = new GitDataStore();
        DataStoreParams params = new DataStoreParams();
        params.put("base_url", "https://github.com/user/repo/blob/main/");

        String url = dataStore.getUrl(params, "src/main/java/Test.java");
        assertEquals("https://github.com/user/repo/blob/main/src/main/java/Test.java", url);
    }

    @Test
    public void test_getUrl_withoutBaseUrl() {
        GitDataStore dataStore = new GitDataStore();
        DataStoreParams params = new DataStoreParams();

        String url = dataStore.getUrl(params, "src/main/java/Test.java");
        assertEquals("", url);
    }

    @Test
    public void test_getUrl_withEmptyBaseUrl() {
        GitDataStore dataStore = new GitDataStore();
        DataStoreParams params = new DataStoreParams();
        params.put("base_url", "");

        String url = dataStore.getUrl(params, "src/main/java/Test.java");
        assertEquals("", url);
    }

    @Test
    public void test_createConfigMap_withDefaultValues() {
        GitDataStore dataStore = new GitDataStore();
        DataStoreParams params = new DataStoreParams();

        Map<String, Object> configMap = dataStore.createConfigMap(params);

        assertNotNull(configMap);
        assertEquals("", configMap.get("base_url"));
        assertEquals(1000000, configMap.get("cache_threshold"));
        assertEquals("tikaExtractor", configMap.get("default_extractor"));
        assertEquals(10000000L, configMap.get("max_size"));
        assertNotNull(configMap.get("repository"));
        assertNotNull(configMap.get("temp_repository_path"));

        // Clean up temporary repository
        File tempRepo = (File) configMap.get("temp_repository_path");
        if (tempRepo != null && tempRepo.exists()) {
            deleteDirectory(tempRepo);
        }
    }

    @Test
    public void test_createConfigMap_withCustomValues() {
        GitDataStore dataStore = new GitDataStore();
        DataStoreParams params = new DataStoreParams();
        params.put("base_url", "https://example.com/");
        params.put("cache_threshold", "2000000");
        params.put("default_extractor", "customExtractor");
        params.put("max_size", "20000000");

        Map<String, Object> configMap = dataStore.createConfigMap(params);

        assertNotNull(configMap);
        assertEquals("https://example.com/", configMap.get("base_url"));
        assertEquals(2000000, configMap.get("cache_threshold"));
        assertEquals("customExtractor", configMap.get("default_extractor"));
        assertEquals(20000000L, configMap.get("max_size"));

        // Clean up temporary repository
        File tempRepo = (File) configMap.get("temp_repository_path");
        if (tempRepo != null && tempRepo.exists()) {
            deleteDirectory(tempRepo);
        }
    }

    @Test
    public void test_createConfigMap_withExtractors() {
        GitDataStore dataStore = new GitDataStore();
        DataStoreParams params = new DataStoreParams();
        params.put("extractors", "text/.*:textExtractor,application/pdf:pdfExtractor");

        Map<String, Object> configMap = dataStore.createConfigMap(params);

        assertNotNull(configMap);
        assertNotNull(configMap.get("extractors"));

        // Clean up temporary repository
        File tempRepo = (File) configMap.get("temp_repository_path");
        if (tempRepo != null && tempRepo.exists()) {
            deleteDirectory(tempRepo);
        }
    }

    @Test
    public void test_getContentInputStream_inMemory() throws IOException {
        GitDataStore dataStore = new GitDataStore();

        // Create a small output stream that stays in memory (threshold = 1000 bytes)
        DeferredFileOutputStream dfos = new DeferredFileOutputStream(1000, "test-", ".tmp", null);
        String testData = "test content";
        dfos.write(testData.getBytes());
        dfos.flush();

        assertTrue(dfos.isInMemory());

        InputStream is = dataStore.getContentInputStream(dfos);
        assertNotNull(is);

        byte[] buffer = new byte[testData.length()];
        int bytesRead = is.read(buffer);
        assertEquals(testData.length(), bytesRead);
        assertEquals(testData, new String(buffer));

        is.close();
    }

    @Test
    public void test_getContentInputStream_onDisk() throws IOException {
        GitDataStore dataStore = new GitDataStore();

        // Create a large output stream that spills to disk (threshold = 10 bytes)
        DeferredFileOutputStream dfos = new DeferredFileOutputStream(10, "test-", ".tmp", null);
        String testData = "This is a test content that exceeds the threshold";
        dfos.write(testData.getBytes());
        dfos.flush();

        assertFalse(dfos.isInMemory());
        assertNotNull(dfos.getFile());

        InputStream is = dataStore.getContentInputStream(dfos);
        assertNotNull(is);

        byte[] buffer = new byte[testData.length()];
        int bytesRead = is.read(buffer);
        assertEquals(testData.length(), bytesRead);
        assertEquals(testData, new String(buffer));

        is.close();

        // Clean up temp file
        File tempFile = dfos.getFile();
        if (tempFile != null && tempFile.exists()) {
            tempFile.delete();
        }
    }

    // These three tests exercise the REAL GitDataStore#getUrlFilter (no override): it looks up a UrlFilter
    // component via ComponentUtil, so a RecordingUrlFilter test double is registered as that component
    // (the same "fake the collaborator, exercise the real method" pattern runProcessFileCapturingResultMap
    // uses for SystemHelper/CrawlerStatsHelper). This replaces the previous versions, which claimed to "call
    // parent implementation to test it" but actually overrode getUrlFilter with a hand-rolled reimplementation
    // that never called super, so the real method was never exercised and only assertNotNull(filter) was
    // checked.
    @Test
    public void test_getUrlFilter_withIncludePattern() {
        final RecordingUrlFilter fakeFilter = new RecordingUrlFilter();
        ComponentUtil.register(fakeFilter, UrlFilter.class.getCanonicalName());
        final GitDataStore dataStore = new GitDataStore();

        final DataStoreParams params = new DataStoreParams();
        params.put("include_pattern", ".*\\.java");

        final UrlFilter filter = dataStore.getUrlFilter(params);

        assertSame(fakeFilter, filter);
        assertEquals(1, fakeFilter.includePatterns.size());
        assertTrue(filter.match("src/main/java/App.java"));
        assertFalse(filter.match("README.md"));
    }

    @Test
    public void test_getUrlFilter_withExcludePattern() {
        final RecordingUrlFilter fakeFilter = new RecordingUrlFilter();
        ComponentUtil.register(fakeFilter, UrlFilter.class.getCanonicalName());
        final GitDataStore dataStore = new GitDataStore();

        final DataStoreParams params = new DataStoreParams();
        params.put("exclude_pattern", ".*\\.class");

        final UrlFilter filter = dataStore.getUrlFilter(params);

        assertSame(fakeFilter, filter);
        assertEquals(1, fakeFilter.excludePatterns.size());
        assertTrue(filter.match("App.java"));
        assertFalse(filter.match("App.class"));
    }

    @Test
    public void test_getUrlFilter_withBothPatterns() {
        final RecordingUrlFilter fakeFilter = new RecordingUrlFilter();
        ComponentUtil.register(fakeFilter, UrlFilter.class.getCanonicalName());
        final GitDataStore dataStore = new GitDataStore();

        final DataStoreParams params = new DataStoreParams();
        params.put("include_pattern", ".*\\.java");
        params.put("exclude_pattern", ".*Test\\.java");

        final UrlFilter filter = dataStore.getUrlFilter(params);

        assertSame(fakeFilter, filter);
        assertEquals(1, fakeFilter.includePatterns.size());
        assertEquals(1, fakeFilter.excludePatterns.size());
        // Matches the include pattern and not the exclude pattern.
        assertTrue(filter.match("src/main/java/App.java"));
        // Matches the include pattern but is also excluded.
        assertFalse(filter.match("src/main/java/AppTest.java"));
        // Does not even match the include pattern.
        assertFalse(filter.match("README.md"));
    }

    /**
     * A {@link UrlFilter} test double that implements real include/exclude matching (mirroring
     * {@code UrlFilterImpl#match}), used as the component {@link GitDataStore#getUrlFilter} looks up so the
     * real method's wiring (addInclude/addExclude/init calls) is exercised without needing a full crawler
     * container (the real {@code UrlFilterImpl} depends on a DI-injected {@code CrawlerContainer} that isn't
     * available in this lightweight unit-test container).
     */
    private static final class RecordingUrlFilter implements UrlFilter {
        private final List<java.util.regex.Pattern> includePatterns = new ArrayList<>();
        private final List<java.util.regex.Pattern> excludePatterns = new ArrayList<>();

        @Override
        public void init(final String sessionId) {
            // no-op: init() being called at all (without throwing) is implicitly verified by every test
            // in this class reaching its assertions, since GitDataStore#getUrlFilter calls it unconditionally.
        }

        @Override
        public boolean match(final String url) {
            if (!includePatterns.isEmpty() && includePatterns.stream().noneMatch(p -> p.matcher(url).matches())) {
                return false;
            }
            return excludePatterns.stream().noneMatch(p -> p.matcher(url).matches());
        }

        @Override
        public void addInclude(final String urlPattern) {
            includePatterns.add(java.util.regex.Pattern.compile(urlPattern));
        }

        @Override
        public void addExclude(final String urlPattern) {
            excludePatterns.add(java.util.regex.Pattern.compile(urlPattern));
        }

        @Override
        public void processUrl(final String url) {
            // no-op: not exercised by getUrlFilter.
        }

        @Override
        public void clear() {
            includePatterns.clear();
            excludePatterns.clear();
        }
    }

    private void deleteDirectory(File directory) {
        if (directory.exists()) {
            File[] files = directory.listFiles();
            if (files != null) {
                for (File file : files) {
                    if (file.isDirectory()) {
                        deleteDirectory(file);
                    } else {
                        file.delete();
                    }
                }
            }
            directory.delete();
        }
    }

    public static class MockUrlFilter implements UrlFilter {

        @Override
        public void init(String sessionId) {
            // no-op
        }

        @Override
        public boolean match(String url) {
            return true;
        }

        @Override
        public void addInclude(String urlPattern) {
            // no-op
        }

        @Override
        public void addExclude(String urlPattern) {
            // no-op
        }

        @Override
        public void processUrl(String url) {
            // no-op
        }

        @Override
        public void clear() {
            // no-op
        }
    }
}
