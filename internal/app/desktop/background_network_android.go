package desktop

import (
	"gioui.org/app"
	"git.wow.st/gmp/jni"
	"github.com/rs/zerolog/log"
)

// Called in order from the window loop. Only the application context
// crosses the bridge, so the service never retains a Gio view or activity.
func platformBackgroundNetwork(enabled bool, channel, status string) {
	err := jni.Do(jni.JVMFor(app.JavaVM()), func(env jni.Env) error {
		ctx := jni.Object(app.AppContext())
		cls, err := jni.LoadClass(env, jni.ClassLoaderFor(env, ctx), "chat.corsa.NetworkService")
		if err != nil {
			return err
		}
		set := jni.GetStaticMethodID(env, cls, "setEnabled", "(Landroid/content/Context;ZLjava/lang/String;Ljava/lang/String;)V")
		flag := jni.Value(jni.FALSE)
		if enabled {
			flag = jni.Value(jni.TRUE)
		}
		return jni.CallStaticVoidMethod(env, cls, set, jni.Value(ctx), flag,
			jni.Value(jni.JavaString(env, channel)), jni.Value(jni.JavaString(env, status)))
	})
	if err != nil {
		log.Warn().Err(err).Bool("enabled", enabled).Msg("could not update the Android network service")
	}
}
