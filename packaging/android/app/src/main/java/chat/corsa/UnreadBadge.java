package chat.corsa;

import android.Manifest;
import android.app.Activity;
import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.content.pm.PackageManager;
import android.os.Build;
import android.os.Handler;
import android.os.Looper;
import android.view.View;

import java.lang.ref.WeakReference;

public final class UnreadBadge {
    private static final String CHANNEL = "unread_messages";
    private static final int NOTIFICATION_ID = 1;
    private static final Handler main = new Handler(Looper.getMainLooper());
    // Accessed only on the main thread.
    private static WeakReference<View> currentView = new WeakReference<>(null);
    private static int unread;
    private static String caption;
    private static boolean waitingForPermission;

    public static void bind(View view) {
        main.post(() -> {
            currentView = new WeakReference<>(view);
            view.getViewTreeObserver().addOnWindowFocusChangeListener(focused -> {
                if (focused && waitingForPermission && currentView.get() == view) {
                    publish(view.getContext().getApplicationContext());
                }
            });
        });
    }

    public static void set(Context context, int count, String label) {
        main.post(() -> {
            unread = count;
            caption = label;
            publish(context);
        });
    }

    private static void publish(Context context) {
        NotificationManager manager = context.getSystemService(NotificationManager.class);
        if (unread == 0) {
            waitingForPermission = false;
            manager.cancel(NOTIFICATION_ID);
            return;
        }
        if (Build.VERSION.SDK_INT >= 33 && context.checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS)
                != PackageManager.PERMISSION_GRANTED) {
            waitingForPermission = true;
            View view = currentView.get();
            SharedPreferences prefs = context.getSharedPreferences(CHANNEL, Context.MODE_PRIVATE);
            if (view != null && view.hasWindowFocus() && view.getContext() instanceof Activity
                    && !prefs.getBoolean("asked", false)) {
                prefs.edit().putBoolean("asked", true).apply();
                ((Activity) view.getContext()).requestPermissions(
                        new String[]{Manifest.permission.POST_NOTIFICATIONS}, 1001);
            }
            return;
        }
        waitingForPermission = false;
        Notification.Builder builder;
        if (Build.VERSION.SDK_INT >= 26) {
            NotificationChannel channel = new NotificationChannel(CHANNEL, caption, NotificationManager.IMPORTANCE_LOW);
            channel.setShowBadge(true);
            manager.createNotificationChannel(channel);
            builder = new Notification.Builder(context, CHANNEL);
        } else {
            builder = new Notification.Builder(context).setPriority(Notification.PRIORITY_LOW);
        }
        Intent launch = context.getPackageManager().getLaunchIntentForPackage(context.getPackageName());
        if (launch != null) {
            builder.setContentIntent(PendingIntent.getActivity(context, 0, launch, PendingIntent.FLAG_IMMUTABLE));
        }
        manager.notify(NOTIFICATION_ID, builder.setSmallIcon(android.R.drawable.sym_action_chat)
                .setContentTitle(caption).setContentText(Integer.toString(unread))
                .setNumber(unread).setOnlyAlertOnce(true).setShowWhen(false).build());
    }
}
