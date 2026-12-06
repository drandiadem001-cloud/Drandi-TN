package com.signal.network.pro;

import android.content.Context;

/**
 * Keeps the background sync alive while the app (screen or floating buttons) is in use.
 *
 * The new control server has no per-feature endpoints: its state (appEnabled / lockEnabled / update)
 * arrives through {@link Heartbeat} (POST /api/app/verify every second) and the countdown through
 * {@link TimerSync} (POST /api/app/timer). Reference counted: MainActivity and the overlay service
 * each acquire() it, so both keep following the server even while the app is in the background.
 */
public final class FeatureSync {
    private static final Object LOCK = new Object();
    private static int refs = 0;
    private static Context appCtx = null;

    private FeatureSync() {}

    public static void acquire(Context context) {
        synchronized (LOCK) {
            refs++;
            Context app = context.getApplicationContext() != null ? context.getApplicationContext() : context;
            appCtx = app;
            try { TimerSync.start(app); } catch (Throwable ignored) {}
            try { Heartbeat.start(app); } catch (Throwable ignored) {}
        }
    }

    public static void release() {
        synchronized (LOCK) {
            if (refs > 0) refs--;
            if (refs > 0) return;
            try { TimerSync.stop(); } catch (Throwable ignored) {}
        }
    }

    /** Ask the server right now (resume, button pressed, ...). */
    public static void pokeNow() {
        Context app;
        synchronized (LOCK) { app = appCtx; }
        try { TimerSync.pokeNow(); } catch (Throwable ignored) {}
        if (app != null) { try { Heartbeat.pokeNow(app); } catch (Throwable ignored) {} }
    }
}
