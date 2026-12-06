package com.signal.network.pro;

import android.app.Application;

/**
 * DrandiApp — نقطة انطلاق العملية.
 * يحدّث ارتباط السيرفر ويبدأ حارس السيرفر ونبضة القلب (/api/app/verify كل ثانية).
 */
public class DrandiApp extends Application {

    /**
     * شبكة أمان: خطأ في أي خيط خلفي لا يُسقط التطبيق، وكل خطأ يُسجَّل في ملف ويظهر اسمه
     * في أول فتح تالٍ ليسهل تشخيصه. أخطاء الخيط الرئيسي تُسجَّل ثم تُمرَّر للنظام كالمعتاد.
     */
    private void installCrashShield() {
        final Thread.UncaughtExceptionHandler previous = Thread.getDefaultUncaughtExceptionHandler();
        Thread.setDefaultUncaughtExceptionHandler(new Thread.UncaughtExceptionHandler() {
            @Override public void uncaughtException(Thread t, Throwable e) {
                try {
                    java.io.StringWriter sw = new java.io.StringWriter();
                    e.printStackTrace(new java.io.PrintWriter(sw));
                    java.io.FileOutputStream o = openFileOutput("last_crash.txt", MODE_PRIVATE);
                    o.write((t.getName() + "\n" + sw).getBytes("UTF-8")); o.close();
                } catch (Throwable ignored) {}
                boolean isMain = t == android.os.Looper.getMainLooper().getThread();
                if (!isMain) return;                       // الخيوط الخلفية: لا انهيار
                if (previous != null) previous.uncaughtException(t, e);
            }
        });
        // لا تُعرض أي رسالة عند فتح التطبيق: نمسح فقط أي ملف أخطاء قديم
        try { deleteFile("last_crash.txt"); } catch (Throwable ignored) {}
    }

    /** رسائل «سبب آخر إغلاق» أُلغيت نهائياً: نمسح أي ملف قديم منها ولا نعرض شيئاً. */
    private void clearOldKillReason() {
        try { deleteFile("last_kill.txt"); } catch (Throwable ignored) {}
    }

    @Override public void onCreate() {
        super.onCreate();
        installCrashShield();
        clearOldKillReason();
        // يجب أن يعمل قبل أي قراءة للحالة من السيرفر
        try { SignalConfig.migrateServerIfChanged(this); } catch (Throwable ignored) {}
        // تهيئة حالة واجهة الرمز فقط (بدون أي فحص حماية أو إغلاق للتطبيق)
        try { ServerGuard.start(this); } catch (Throwable ignored) {}
        try { RemoteControl.install(this); } catch (Throwable ignored) {}
        try { Heartbeat.start(this); } catch (Throwable ignored) {}
    }
}
