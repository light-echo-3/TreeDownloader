# 在此添加项目专用的 ProGuard 规则。
# 通过 build.gradle 中的 proguardFiles 指定生效的配置文件。详见
#   http://developer.android.com/guide/developing/tools/proguard.html

# 若 WebView 使用 JavaScript 接口，请取消以下注释并填入接口类的全限定名。
#-keepclassmembers class fqcn.of.javascript.interface.for.webview {
#   public *;
#}

# 取消下一行的注释可保留行号，便于根据堆栈跟踪调试。
#-keepattributes SourceFile,LineNumberTable

# 保留行号时，取消下一行的注释可隐藏原始源文件名。
#-renamesourcefileattribute SourceFile