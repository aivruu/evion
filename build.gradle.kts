plugins {
    `java-library`
}

repositories {
    mavenCentral()
}

dependencies {
    compileOnly("org.jetbrains:annotations:26.0.2-1")
}

java.toolchain.languageVersion.set(JavaLanguageVersion.of(21))