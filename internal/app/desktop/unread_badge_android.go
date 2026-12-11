package desktop

import (
	"gioui.org/app"
	"git.wow.st/gmp/jni"
	"github.com/rs/zerolog/log"
)

func withAndroidBadge(f func(jni.Env, jni.Class) error) error {
	return jni.Do(jni.JVMFor(app.JavaVM()), func(env jni.Env) error {
		loader := jni.ClassLoaderFor(env, jni.Object(app.AppContext()))
		cls, err := jni.LoadClass(env, loader, "chat.corsa.UnreadBadge")
		if err != nil {
			return err
		}
		return f(env, cls)
	})
}

func (w *Window) platformUnreadBadge(e app.ViewEvent, label string) func(int) error {
	// Hand the view to Java now, while Gio's JNI reference is valid. Only
	// the application context is used by subsequent background updates.
	view := e.(app.AndroidViewEvent).View
	if err := withAndroidBadge(func(env jni.Env, cls jni.Class) error {
		bind := jni.GetStaticMethodID(env, cls, "bind", "(Landroid/view/View;)V")
		return jni.CallStaticVoidMethod(env, cls, bind, jni.Value(view))
	}); err != nil {
		log.Warn().Err(err).Msg("could not bind Android notification badge")
	}
	return func(count int) error {
		return withAndroidBadge(func(env jni.Env, cls jni.Class) error {
			set := jni.GetStaticMethodID(env, cls, "set", "(Landroid/content/Context;ILjava/lang/String;)V")
			return jni.CallStaticVoidMethod(env, cls, set, jni.Value(app.AppContext()), jni.Value(count), jni.Value(jni.JavaString(env, label)))
		})
	}
}
