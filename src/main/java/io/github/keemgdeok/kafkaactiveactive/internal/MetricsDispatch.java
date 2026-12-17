package io.github.keemgdeok.kafkaactiveactive.internal;

public final class MetricsDispatch {
    private static final System.Logger LOG = System.getLogger(MetricsDispatch.class.getName());

    private MetricsDispatch() {}

    public static void emit(Runnable callback) {
        try {
            callback.run();
        } catch (RuntimeException failure) {
            LOG.log(System.Logger.Level.WARNING, "SDK metrics listener threw an exception; ignoring", failure);
        }
    }
}
