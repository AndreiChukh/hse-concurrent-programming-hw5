package edu.hse.concurrency.links;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.ThreadFactory;

public class LinkCheckerImpl implements LinkChecker {

    private final PageFetcher fetcher;
    private final ThreadFactory threadFactory;

    public LinkCheckerImpl(PageFetcher fetcher) {
        this(fetcher, Thread.ofVirtual().factory());
    }

    public LinkCheckerImpl(PageFetcher fetcher, ThreadFactory threadFactory) {
        this.fetcher = Objects.requireNonNull(fetcher, "fetcher");
        this.threadFactory = Objects.requireNonNull(threadFactory, "threadFactory");
    }

    @Override
    public CheckReport check(CheckRequest request) throws InterruptedException {
        long startedAt = System.nanoTime();
        Objects.requireNonNull(request, "request");
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
        return ScopedValue.where(CheckContext.CHECK_ID, request.checkId())
                .call(() -> new Traversal(request, startedAt).run());
    }

    private final class Traversal {
        private final CheckRequest request;
        private final long startedAt;
        private final long timeoutNanos;
        private final Semaphore allRequests;
        private final Map<String, Semaphore> hosts = new HashMap<>();
        private final Map<URI, LinkResult> results = new ConcurrentHashMap<>();

        private Traversal(CheckRequest request, long startedAt) {
            this.request = request;
            this.startedAt = startedAt;
            timeoutNanos = request.timeout().toNanos();
            allRequests = new Semaphore(request.maxConcurrentRequests());
        }

        private long remaining() {
            return timeoutNanos - (System.nanoTime() - startedAt);
        }

        private CheckReport run() throws InterruptedException {
            var visited = new HashSet<>(request.startUris());
            List<URI> level = request.startUris();
            int depth = 0;
            while (!level.isEmpty()) {
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                long remaining = remaining();
                if (remaining <= 0) {
                    return report(true);
                }
                var pages = new ConcurrentHashMap<URI, Page>();
                int currentDepth = depth;
                boolean timedOut = false;
                try (var scope = StructuredTaskScope.open(StructuredTaskScope.Joiner.<Void>awaitAll(),
                        config -> config.withThreadFactory(threadFactory)
                                .withTimeout(Duration.ofNanos(remaining)))) {
                    for (URI uri : level) {
                        if (scope.isCancelled() || Thread.currentThread().isInterrupted()) {
                            break;
                        }
                        Semaphore host = hosts.computeIfAbsent(uri.getHost(),
                                ignored -> new Semaphore(request.maxRequestsPerHost()));
                        scope.fork(() -> {
                            fetch(uri, currentDepth, host, pages);
                            return null;
                        });
                    }
                    scope.join();
                } catch (StructuredTaskScope.TimeoutException timeout) {
                    timedOut = true;
                }
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                if (timedOut || results.size() != visited.size()) {
                    return report(true);
                }
                if (depth == request.maxDepth()) {
                    return report(false);
                }
                var next = new ArrayList<URI>();
                for (var entry : pages.entrySet()) {
                    for (URI link : entry.getValue().links()) {
                        if (Thread.interrupted()) {
                            throw new InterruptedException();
                        }
                        if (remaining() <= 0) {
                            return report(true);
                        }
                        PageUris.follow(entry.getKey(), link).ifPresent(uri -> {
                            if (visited.add(uri)) {
                                next.add(uri);
                            }
                        });
                    }
                }
                level = next;
                depth++;
            }
            return report(false);
        }

        private void fetch(URI uri, int depth, Semaphore host, Map<URI, Page> pages)
                throws InterruptedException {
            host.acquire();
            try {
                allRequests.acquire();
                try {
                    if (remaining() <= 0) {
                        return;
                    }
                    Page page;
                    try {
                        page = fetcher.fetch(uri);
                    } catch (IOException error) {
                        if (remaining() > 0) {
                            results.put(uri, new LinkResult(depth, LinkResult.Status.IO_ERROR, null));
                        }
                        return;
                    }
                    if (remaining() > 0) {
                        boolean ok = page.statusCode() >= 200 && page.statusCode() < 300;
                        results.put(uri, new LinkResult(depth,
                                ok ? LinkResult.Status.OK : LinkResult.Status.HTTP_ERROR, page.statusCode()));
                        if (ok) {
                            pages.put(uri, page);
                        }
                    }
                } finally {
                    allRequests.release();
                }
            } finally {
                host.release();
            }
        }

        private CheckReport report(boolean timedOut) throws InterruptedException {
            var report = new CheckReport(timedOut, results);
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            return report;
        }
    }
}
