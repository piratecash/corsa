package chat.corsa;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.Service;
import android.content.Context;
import android.content.Intent;
import android.os.IBinder;
import android.util.Log;

// The Go light client already runs in this process. Do not initialize Gio
// or open the profile again when Android creates the service.
public final class NetworkService extends Service {
    private static final String CHANNEL = "background_network";
    private static final int NOTIFICATION_ID = 2; // UnreadBadge owns 1.

    // Called via JNI on resume, preference changes and language changes.
    public static void setEnabled(Context context, boolean enabled, String channel, String status) {
        UnreadBadge.setBackgroundEnabled(enabled);
        Intent service = new Intent(context, NetworkService.class);
        if (!enabled) {
            context.stopService(service);
            return;
        }
        service.putExtra("channel", channel);
        service.putExtra("status", status);
        context.startForegroundService(service);
    }

    @Override public int onStartCommand(Intent intent, int flags, int startId) {
        // A restarted service without the original Go session cannot receive messages.
        if (intent == null) {
            stopSelf(startId);
            return START_NOT_STICKY;
        }
        try {
            NotificationChannel channel = new NotificationChannel(CHANNEL,
                    intent.getStringExtra("channel"), NotificationManager.IMPORTANCE_LOW);
            channel.setShowBadge(false);
            getSystemService(NotificationManager.class).createNotificationChannel(channel);

            Notification.Builder builder = new Notification.Builder(this, CHANNEL)
                    .setSmallIcon(android.R.drawable.sym_action_chat)
                    .setContentTitle(getApplicationInfo().loadLabel(getPackageManager()))
                    .setContentText(intent.getStringExtra("status"))
                    .setCategory(Notification.CATEGORY_SERVICE)
                    .setOngoing(true)
                    .setOnlyAlertOnce(true)
                    .setShowWhen(false);
            Intent launch = getPackageManager().getLaunchIntentForPackage(getPackageName());
            if (launch != null) {
                builder.setContentIntent(PendingIntent.getActivity(this, 0, launch, PendingIntent.FLAG_IMMUTABLE));
            }
            startForeground(NOTIFICATION_ID, builder.build());
        } catch (IllegalStateException | SecurityException e) {
            // Android can withdraw foreground-start eligibility between resume
            // and this callback. The next resume will retry.
            Log.w("Corsa", "Background connection unavailable", e);
            stopSelf(startId);
        }
        return START_NOT_STICKY;
    }

    @Override public IBinder onBind(Intent intent) {
        return null;
    }
}
