package com.cloudsim.worker;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Best-effort Kubernetes Pod annotation patcher that updates
 * {@code controller.kubernetes.io/pod-deletion-cost} so KEDA/Deployment scale-down
 * prefers evicting idle workers ({@code -10}) over busy workers ({@code 1000000}).
 */
public final class PodDeletionCostUpdater implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(PodDeletionCostUpdater.class.getName());
    private static final String SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount";
    private static final String BUSY_COST = "1000000";
    private static final String IDLE_COST = "-10";

    private final boolean enabled;
    private final URI patchUri;
    private final String token;
    private final HttpClient httpClient;
    private final ExecutorService patchExecutor;

    public PodDeletionCostUpdater(String podName, String namespace) {
        String apiHost = System.getenv("KUBERNETES_SERVICE_HOST");
        String apiPort = System.getenv("KUBERNETES_SERVICE_PORT_HTTPS");
        if (apiPort == null || apiPort.isBlank()) {
            apiPort = System.getenv("KUBERNETES_SERVICE_PORT");
        }
        Path tokenPath = Path.of(SA_DIR, "token");
        Path nsPath = Path.of(SA_DIR, "namespace");
        Path caPath = Path.of(SA_DIR, "ca.crt");

        String resolvedNs = namespace;
        if ((resolvedNs == null || resolvedNs.isBlank()) && Files.isRegularFile(nsPath)) {
            resolvedNs = readTrimmed(nsPath);
        }

        if (podName == null || podName.isBlank()
                || resolvedNs == null || resolvedNs.isBlank()
                || apiHost == null || apiHost.isBlank()
                || !Files.isRegularFile(tokenPath)) {
            this.enabled = false;
            this.patchUri = null;
            this.token = null;
            this.httpClient = null;
            this.patchExecutor = null;
            return;
        }

        String resolvedPort = (apiPort == null || apiPort.isBlank()) ? "443" : apiPort;
        this.token = readTrimmed(tokenPath);
        this.patchUri = URI.create(
                "https://" + apiHost + ":" + resolvedPort
                        + "/api/v1/namespaces/" + resolvedNs + "/pods/" + podName);

        HttpClient client = null;
        boolean ok = false;
        try {
            SSLContext ssl = buildSslContext(caPath);
            client = HttpClient.newBuilder()
                    .sslContext(ssl)
                    .connectTimeout(Duration.ofSeconds(3))
                    .build();
            ok = true;
        } catch (Exception ex) {
            LOG.log(Level.WARNING, "Disabling pod-deletion-cost updates due to TLS setup failure", ex);
        }
        this.enabled = ok && this.token != null && !this.token.isBlank();
        this.httpClient = client;
        this.patchExecutor = this.enabled
                ? Executors.newSingleThreadExecutor(r -> {
                    Thread t = new Thread(r, "pod-deletion-cost");
                    t.setDaemon(true);
                    return t;
                })
                : null;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setBusy(boolean busy) {
        if (!enabled) {
            return;
        }
        String cost = busy ? BUSY_COST : IDLE_COST;
        patchExecutor.execute(() -> patchCost(cost));
    }

    private void patchCost(String cost) {
        String body = "{\"metadata\":{\"annotations\":{\"controller.kubernetes.io/pod-deletion-cost\":\""
                + Objects.requireNonNull(cost) + "\"}}}";
        try {
            HttpRequest req = HttpRequest.newBuilder(patchUri)
                    .timeout(Duration.ofSeconds(5))
                    .header("Authorization", "Bearer " + token)
                    .header("Content-Type", "application/strategic-merge-patch+json")
                    .method("PATCH", HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() >= 300) {
                LOG.warning("pod-deletion-cost patch HTTP " + resp.statusCode() + ": " + resp.body());
            }
        } catch (Exception ex) {
            LOG.log(Level.FINE, "Best-effort pod-deletion-cost patch failed", ex);
        }
    }

    private static String readTrimmed(Path path) {
        try {
            return Files.readString(path, StandardCharsets.UTF_8).trim();
        } catch (Exception ex) {
            return null;
        }
    }

    private static SSLContext buildSslContext(Path caPath) throws Exception {
        if (!Files.isRegularFile(caPath)) {
            return SSLContext.getDefault();
        }
        byte[] certBytes = Files.readAllBytes(caPath);
        CertificateFactory cf = CertificateFactory.getInstance("X.509");
        KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
        ks.load(null, null);
        int idx = 0;
        for (Certificate cert : cf.generateCertificates(new ByteArrayInputStream(certBytes))) {
            ks.setCertificateEntry("k8s-ca-" + idx++, cert);
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ks);
        SSLContext ssl = SSLContext.getInstance("TLS");
        ssl.init(null, tmf.getTrustManagers(), null);
        return ssl;
    }

    @Override
    public void close() {
        if (patchExecutor != null) {
            patchExecutor.shutdown();
        }
    }
}
