package com.signal.network.pro;

import android.content.Context;

/**
 * Heartbeat — نبضة قلب مع سيرفر التحكم: POST /api/app/verify كل ثانية.
 *
 * ردّ السيرفر يحمل appEnabled / lockEnabled / updateEnabled / updateUrl / updateButtonText،
 * ويُطبَّق فوراً داخل {@link LicenseManager} (إغلاق التطبيق، شاشة المفتاح، شاشة التحديث).
 * إن طلب السيرفر الإغلاق (appEnabled=false) يُغلق التطبيق بالكامل فوراً.
 */
public final class Heartbeat {

    private static final long INTERVAL_MS = 1_000L;

    private static volatile Thread thread;

    private Heartbeat() {}

    /** اطلب نبضة فورية الآن دون انتظار الـ interval. */
    public static synchronized void pokeNow(Context context) {
        if (thread != null && thread.isAlive()) {
            thread.interrupt(); // يوقظ sleep() فوراً
        } else {
            start(context); // يبدأ من جديد إن كان متوقفاً
        }
    }

    public static synchronized void start(Context context) {
        if (thread != null && thread.isAlive()) return;
        final Context app = context.getApplicationContext() != null
                ? context.getApplicationContext() : context;
        thread = new Thread(new Runnable() {
            @Override public void run() { loop(app); }
        }, "drandi-heartbeat");
        thread.setDaemon(true);
        thread.start();
    }

    private static void loop(Context app) {
        sleepQuiet(300L);
        while (true) {
            long began = android.os.SystemClock.elapsedRealtime();
            try {
                LicenseManager.heartbeat(app, null);
            } catch (Throwable ignored) {}
            long left = INTERVAL_MS - (android.os.SystemClock.elapsedRealtime() - began);
            if (left > 0L) sleepQuiet(left);
        }
    }

    /** نوم قابل للمقاطعة: pokeNow() يوقظه فوراً دون إيقاف الحلقة. */
    private static void sleepQuiet(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.interrupted(); // مسح الـ flag حتى لا تتوقف الحلقة
        }
    }
}
