import com.github.jengelman.gradle.plugins.shadow.tasks.ShadowJar
import de.undercouch.gradle.tasks.download.Download
import org.jetbrains.kotlin.gradle.tasks.KotlinJvmCompile
import suwayomi.gradle.VerifyJavaArtifactTask
import java.security.MessageDigest
import java.time.Instant
import java.util.zip.ZipFile

plugins {
    id(
        libs.plugins.kotlin.jvm
            .get()
            .pluginId,
    )
    id(
        libs.plugins.kotlin.serialization
            .get()
            .pluginId,
    )
    id(
        libs.plugins.ktlint
            .get()
            .pluginId,
    )
    application
    alias(libs.plugins.shadowjar)
    id(
        libs.plugins.buildconfig
            .get()
            .pluginId,
    )
    id(
        libs.plugins.jte
            .get()
            .pluginId,
    )
}

val legacyH2Migration =
    configurations.create("legacyH2Migration") {
        isCanBeConsumed = false
        isCanBeResolved = true
        isTransitive = false
    }

dependencies {
    // Shared
    implementation(libs.bundles.shared)
    testImplementation(libs.bundles.sharedTest)

    // OkHttp
    implementation(libs.bundles.okhttp)
    implementation(libs.okio)

    // Javalin api
    implementation(libs.bundles.javalin)
    implementation(libs.bundles.jackson)

    // GraphQL
    implementation(libs.graphql.kotlin.server)
    implementation(libs.graphql.kotlin.scheme)
    implementation(libs.graphql.java.scalars)

    // Exposed ORM
    implementation(libs.bundles.exposed)
    implementation(libs.postgres)
    implementation(libs.h2)
    implementation(libs.hikaricp)
    add(legacyH2Migration.name, "com.h2database:h2:1.4.200")

    // Exposed Migrations
    implementation(libs.exposed.migrations)

    // tray icon
    implementation(libs.bundles.systemtray)

    // dependencies of Mihon (Tachiyomi) extensions, some are duplicate, keeping it here for reference
    implementation(libs.injekt)
    implementation(libs.okhttp.core)
    implementation(libs.rxjava)
    implementation(libs.jsoup)

    // ComicInfo
    implementation(libs.serialization.xml.core)
    implementation(libs.serialization.xml)

    // Sort
    implementation(libs.sort)

    // asm for ByteCodeEditor(fixing SimpleDateFormat) (must match Dex2Jar version)
    implementation(libs.asm)

    // Disk & File
    implementation(libs.cache4k)
    implementation(libs.zip4j)
    implementation(libs.commonscompress)
    implementation(libs.junrar)

    // AES/CBC/PKCS7Padding Cypher provider for zh.copymanga
    implementation(libs.bouncycastle)

    // AndroidCompat
    implementation(projects.androidCompat)
    implementation(projects.androidCompat.config)

    // i18n
    implementation(projects.server.i18n)

    // Settings module
    implementation(projects.server.serverConfig)

    // uncomment to test extensions directly
//    implementation(fileTree("lib/"))
    implementation(kotlin("script-runtime"))

    testImplementation(libs.mockk)

    implementation(libs.cron4j)

    implementation(libs.cronUtils)

    implementation(libs.jwt)

    compileOnly(libs.kte)
}

jte {
    generate()
}

application {
    applicationDefaultJvmArgs =
        listOf(
            "-Djunrar.extractor.thread-keep-alive-seconds=30",
        )
    mainClass.set(MainClass)
}

sourceSets {
    main {
        resources {
            srcDir("src/main/resources")
            srcDir("build/generated/src/main/resources")
        }
        kotlin {
            srcDir("build/generated/src/main/kotlin")
        }
    }
    test {
        resources {
            srcDir("build/generated/src/test/resources")
        }
    }
}

// Komu (ADR-0084 Review 2): development-only qualification entry points.
// They are never part of the server JAR; `qualificationJar` packages them for
// a DEBUG app to put on the JVM class path, and the tests use them directly.
val qualification: SourceSet by sourceSets.creating {
    compileClasspath += sourceSets.main.get().output + sourceSets.main.get().compileClasspath
    runtimeClasspath += sourceSets.main.get().output + sourceSets.main.get().runtimeClasspath
}
sourceSets.test {
    compileClasspath += qualification.output
    runtimeClasspath += qualification.output
}
// Like tests, the qualification sees main's internal declarations.
kotlin.target.compilations.named("qualification") {
    associateWith(kotlin.target.compilations.getByName("main"))
}

buildConfig {
    className("BuildConfig")
    packageName("suwayomi.tachidesk.server.generated")

    useKotlinOutput()

    fun quoteWrap(obj: Any): String = """"$obj""""

    buildConfigField("String", "NAME", quoteWrap(rootProject.name))
    buildConfigField("String", "VERSION", quoteWrap(getTachideskVersion()))
    buildConfigField("String", "REVISION", quoteWrap(getTachideskRevision()))
    buildConfigField("String", "BUILD_TYPE", quoteWrap(if (System.getenv("ProductBuildType") == "Stable") "Stable" else "Preview"))
    val buildTime =
        System
            .getenv("SOURCE_DATE_EPOCH")
            ?.toLongOrNull()
            ?: Instant.now().epochSecond
    buildConfigField("long", "BUILD_TIME", buildTime.toString())

    buildConfigField("String", "WEBUI_TAG", quoteWrap(webUIRevisionTag))

    buildConfigField("String", "GITHUB", quoteWrap("https://github.com/Suwayomi/Suwayomi-Server"))
    buildConfigField("String", "DISCORD", quoteWrap("https://discord.gg/DDZdqZWaHA"))
    buildConfigField("String", "JCEF_VERSION", quoteWrap(libs.versions.jcef.get()))
    buildConfigField("String", "JCEF_JBR_RELEASE", quoteWrap(webviewJbrRelease))
}

tasks {
    // The root build makes every Kotlin compile depend on `ktlintFormat`; the
    // main and test compiles predate that rule, this one would not. Keep the
    // qualification compile out of source formatting like them.
    named("compileQualificationKotlin") {
        setDependsOn(dependsOn.filterNot { it == "ktlintFormat" })
    }

    register<Jar>("qualificationJar") {
        archiveFileName.set("komu-cover-qualification.jar")
        destinationDirectory.set(layout.buildDirectory.dir("qualification"))
        from(qualification.output) { exclude("app/komu/webview/**") }
        isPreserveFileTimestamps = false
        isReproducibleFileOrder = true
    }

    // Komu (ADR-0087 Review 1): the WebView contract diagnostic, for DEBUG app builds.
    register<Jar>("webviewQualificationJar") {
        archiveFileName.set("komu-webview-qualification.jar")
        destinationDirectory.set(layout.buildDirectory.dir("qualification"))
        from(qualification.output) { include("app/komu/webview/**") }
        isPreserveFileTimestamps = false
        isReproducibleFileOrder = true
    }

    val packagedServer = named<com.github.jengelman.gradle.plugins.shadow.tasks.ShadowJar>("shadowJar")
    val legacyH2Sha256 = "3ad9ac4b6aae9cd9d3ac1c447465e1ed06019b851b893dd6a8d76ddb6d85bca6"
    val verifyLegacyH2MigrationArtifact =
        register("verifyLegacyH2MigrationArtifact") {
            inputs.files(legacyH2Migration)
            doLast {
                val artifact = legacyH2Migration.singleFile
                val digest = MessageDigest.getInstance("SHA-256")
                artifact.inputStream().use { input ->
                    val buffer = ByteArray(DEFAULT_BUFFER_SIZE)
                    while (true) {
                        val read = input.read(buffer)
                        if (read < 0) {
                            break
                        }
                        digest.update(buffer, 0, read)
                    }
                }
                val actual = digest.digest().joinToString("") { byte -> "%02x".format(byte) }
                check(actual == legacyH2Sha256) {
                    "Unexpected SHA-256 for pinned H2 1.4.200 migration artifact"
                }
            }
        }

    fun ShadowJar.configureCommonFatJar(classifier: String) {
        isZip64 = true
        isPreserveFileTimestamps = false
        isReproducibleFileOrder = true
        manifest {
            attributes(
                "Main-Class" to MainClass,
                "Implementation-Title" to rootProject.name,
                "Implementation-Vendor" to "The Suwayomi Project",
                "Specification-Version" to getTachideskVersion(),
                "Implementation-Version" to getTachideskRevision(),
                "Multi-Release" to true, // needed for polyglot
                "X-JBR-Release" to webviewJbrRelease,
            )
        }
        archiveBaseName.set(rootProject.name)
        archiveVersion.set(getTachideskVersion())
        archiveClassifier.set(classifier)
        destinationDirectory.set(File("$rootDir/server/build"))
        // The embedded server is launched as one classpath JAR. Module
        // descriptors from individual dependencies become false and
        // order-dependent once Shadow merges those dependencies together.
        exclude("module-info.class")
        exclude("META-INF/versions/**/module-info.class")
        // Strip merged dependency JAR signatures (e.g. BouncyCastle META-INF/*.RSA/*.SF)
        // so the JVM launcher never rejects the fat JAR with SecurityException.
        exclude("META-INF/*.SF", "META-INF/*.DSA", "META-INF/*.RSA", "META-INF/*.EC")
        // Strip AOSP UI resources bundled inside android-jar (wallpapers, drawables,
        // layouts, compiled resources.arsc, demo assets) while preserving all stub
        // classes, dex2jar's res/Hex.class, and AOSP NOTICES/*.
        exclude { details ->
            val path = details.path
            path == "resources.arsc" ||
                path == "AndroidManifest.xml" ||
                path.startsWith("assets/") ||
                (path.startsWith("res/") && !path.endsWith(".class"))
        }
        // Exclude three unreferenced NotoSans TTF fonts (~10.6 MB compressed);
        // AndroidCompat Typeface.java only loads NotoSans, NotoSerif, NotoSansMono,
        // NotoSansSymbols2, and NotoEmoji.
        exclude("font/NotoSans/NotoColorEmoji-Regular.ttf")
        exclude("font/NotoSans/NotoSerif-Italic-VariableFont_wdth,wght.ttf")
        exclude("font/NotoSans/NotoSans-Italic-VariableFont_wdth,wght.ttf")
        // Keep one class/resource definition while allowing every service provider
        // to reach Shadow's merger. OpenJ9 must not depend on duplicate ZIP order.
        duplicatesStrategy = DuplicatesStrategy.EXCLUDE
        filesMatching("META-INF/services/**") {
            duplicatesStrategy = DuplicatesStrategy.INCLUDE
        }
        mergeServiceFiles("META-INF/services")
        failOnDuplicateEntries = true
        dependencies {
            // The deprecated GraalVM js-community POM chain declares `<type>pom</type>`
            // dependencies, which puts literal .pom artifacts on the resolved classpath.
            // Shadow 9 expands every classpath file with zipTree() and fails with
            // "Cannot expand ZIP" on them (GradleUp/shadow#1716). Excluding the
            // POM-only metapackages drops just those .pom files; the actual jars
            // (js-language, truffle-runtime) are still shadowed and their
            // META-INF/services files are still merged by mergeServiceFiles.
            exclude(dependency("org.graalvm.js:js-community:.*"))
            exclude(dependency("org.graalvm.js:js:.*"))
        }
    }

    shadowJar {
        configureCommonFatJar(classifier = "")
    }

    val embeddedShadowJar =
        register<ShadowJar>("embeddedShadowJar") {
            group = "shadow"
            description = "Builds the slimmed embedded iOS/arm64 fat JAR without desktop-only dependencies"
            from(sourceSets.main.get().output)
            configurations.set(listOf(project.configurations.runtimeClasspath.get()))
            configureCommonFatJar(classifier = "embedded")
            // Exclude foreign desktop OS native binaries while keeping macOS arm64
            // WebP writer and zstd-kmp dylibs for host Apple Silicon qualification.
            exclude("native/Linux/**")
            exclude("native/Windows/**")
            exclude("native/Mac/x86_64/**")
            exclude("jni/amd64/**")
            exclude("jni/x86_64/**")
            exclude("jni/aarch64/*.so")
            exclude("jni/aarch64/*.dll")
            dependencies {
                // Desktop KCEF/JCEF browser (iOS uses WKWebViewProvider via JsExecutor JNI).
                exclude(dependency("org.jetbrains.intellij.deps.jcef:jcef:.*"))
                // Desktop SystemTray and JNA (iOS/macOS/Linux AppDirs does not use JNA).
                exclude(dependency("com.dorkbox:.*:.*"))
                exclude(dependency("net.java.dev.jna:.*:.*"))
                // PostgreSQL JDBC driver (embedded iOS is H2-only).
                exclude(dependency("org.postgresql:postgresql:.*"))
                exclude(dependency("org.checkerframework:checker-qual:.*"))
                // Apache Batik SVG rasterizer pulled by moko-resources (server:i18n has zero SVGs/images).
                exclude(dependency("org.apache.xmlgraphics:.*:.*"))
                exclude(dependency("xml-apis:xml-apis-ext:.*"))
            }
        }

    val verifyEmbeddedJava17Artifact =
        register<VerifyJavaArtifactTask>("verifyEmbeddedJava17Artifact") {
            group = "verification"
            description = "Verifies that every class visible to embedded Java 17 uses compatible bytecode"
            dependsOn(packagedServer)
            archiveFile.set(packagedServer.flatMap { it.archiveFile })
            targetJava.set(libs.versions.jvmTarget.map(String::toInt))
        }

    val verifyEmbeddedSlimJava17Artifact =
        register<VerifyJavaArtifactTask>("verifyEmbeddedSlimJava17Artifact") {
            group = "verification"
            description = "Verifies Java 17 bytecode compatibility for the slimmed embedded fat JAR"
            dependsOn(embeddedShadowJar)
            archiveFile.set(embeddedShadowJar.flatMap { it.archiveFile })
            targetJava.set(libs.versions.jvmTarget.map(String::toInt))
        }

    val verifyEmbeddedSlimPackaging =
        register("verifyEmbeddedSlimPackaging") {
            group = "verification"
            description = "Verifies required classes/SPIs/notices are kept and stripped desktop surfaces are absent"
            dependsOn(embeddedShadowJar)
            val jarFile = embeddedShadowJar.flatMap { it.archiveFile }
            inputs.file(jarFile)
            doLast {
                val archive = jarFile.get().asFile
                ZipFile(archive).use { zip ->
                    val entries =
                        zip
                            .entries()
                            .asSequence()
                            .map { it.name }
                            .toSet()
                    val sigOffender =
                        entries.firstOrNull {
                            it.startsWith("META-INF/") &&
                                (it.endsWith(".SF") || it.endsWith(".DSA") || it.endsWith(".RSA") || it.endsWith(".EC"))
                        }
                    check(sigOffender == null) { "Embedded fat JAR must not contain merged JAR signatures: $sigOffender" }
                    val requiredEntries =
                        listOf(
                            "suwayomi/tachidesk/MainKt.class",
                            "app/komu/security/EmbeddedCapabilityHandler.class",
                            "res/Hex.class",
                            "NOTICES/libcore-NOTICE",
                            "NOTICES/ojluni-NOTICE",
                            "h2-migration/h2-1.4.200.bin",
                            "font/NotoSans/NotoSans-VariableFont_wdth,wght.ttf",
                            "font/NotoSans/NotoSerif-VariableFont_wdth,wght.ttf",
                            "font/NotoSans/NotoSansMono-VariableFont_wdth,wght.ttf",
                            "font/NotoSans/NotoSansSymbols2-Regular.ttf",
                            "font/NotoSans/NotoEmoji-VariableFont_wght.ttf",
                            "native/Mac/aarch64/libwebp-imageio.dylib",
                            "jni/aarch64/libzstd-kmp.dylib",
                        )
                    for (required in requiredEntries) {
                        check(required in entries) { "Embedded fat JAR is missing required entry: $required" }
                    }
                    val forbiddenPrefixes =
                        listOf(
                            "com/jetbrains/cef/",
                            "org/cef/",
                            "dorkbox/",
                            "com/sun/jna/",
                            "org/postgresql/",
                            "org/apache/batik/",
                            "org/apache/xmlgraphics/",
                            "native/Linux/",
                            "native/Windows/",
                            "native/Mac/x86_64/",
                            "jni/amd64/",
                            "jni/x86_64/",
                            "assets/",
                        )
                    for (prefix in forbiddenPrefixes) {
                        val offender = entries.firstOrNull { it.startsWith(prefix) }
                        check(offender == null) { "Embedded fat JAR still contains stripped surface '$prefix': $offender" }
                    }
                    val forbiddenExact =
                        listOf(
                            "resources.arsc",
                            "AndroidManifest.xml",
                            "font/NotoSans/NotoColorEmoji-Regular.ttf",
                            "font/NotoSans/NotoSerif-Italic-VariableFont_wdth,wght.ttf",
                            "font/NotoSans/NotoSans-Italic-VariableFont_wdth,wght.ttf",
                        )
                    for (exact in forbiddenExact) {
                        check(exact !in entries) { "Embedded fat JAR still contains stripped entry: $exact" }
                    }
                    val sqlDrivers =
                        zip
                            .getEntry("META-INF/services/java.sql.Driver")
                            ?.let { zip.getInputStream(it).bufferedReader().readText() }
                            .orEmpty()
                    check("org.h2.Driver" in sqlDrivers) { "H2 JDBC driver missing from META-INF/services/java.sql.Driver" }
                    check("org.postgresql.Driver" !in sqlDrivers) { "PostgreSQL driver must be absent from embedded java.sql.Driver" }

                    val imageWriters =
                        zip
                            .getEntry("META-INF/services/javax.imageio.spi.ImageWriterSpi")
                            ?.let { zip.getInputStream(it).bufferedReader().readText() }
                            .orEmpty()
                    check("com.luciad.imageio.webp.WebPImageWriterSpi" in imageWriters) {
                        "WebPImageWriterSpi missing from embedded META-INF/services/javax.imageio.spi.ImageWriterSpi"
                    }
                }
            }
        }

    check {
        dependsOn(verifyEmbeddedJava17Artifact, verifyEmbeddedSlimJava17Artifact, verifyEmbeddedSlimPackaging)
    }

    test {
        useJUnitPlatform {
            if (!project.hasProperty("masstest")) {
                exclude("**/masstest/*")
            }
        }
        testLogging {
            showStandardStreams = true
            events("passed", "skipped", "failed")
        }
    }

    withType<KotlinJvmCompile> {
        compilerOptions {
            freeCompilerArgs.add(
                "-opt-in=kotlinx.serialization.ExperimentalSerializationApi",
            )
        }
    }

    named<Copy>("processResources") {
        duplicatesStrategy = DuplicatesStrategy.INCLUDE
        mustRunAfter("downloadWebUI")
        dependsOn(verifyLegacyH2MigrationArtifact)
        from(legacyH2Migration) {
            into("h2-migration")
            rename { "h2-1.4.200.bin" }
        }
    }

    register<Download>("downloadWebUI") {
        src("https://github.com/Suwayomi/Suwayomi-WebUI-preview/releases/download/$webUIRevisionTag/Suwayomi-WebUI-$webUIRevisionTag.zip")
        dest("src/main/resources/WebUI.zip")

        fun shouldOverwrite(): Boolean {
            val zipPath = project.projectDir.absolutePath + "/src/main/resources/WebUI.zip"
            val zipFile = net.lingala.zip4j.ZipFile(zipPath)

            var shouldOverwrite = true
            if (zipFile.isValidZipFile) {
                val zipRevision =
                    zipFile.getInputStream(zipFile.getFileHeader("revision")).bufferedReader().use {
                        it.readText().trim()
                    }

                if (zipRevision == webUIRevisionTag) {
                    shouldOverwrite = false
                }
            }

            return shouldOverwrite
        }

        overwrite(shouldOverwrite())
    }

    register("runElectron") {
        group = "application"
        finalizedBy(run)
        doFirst {
            application.applicationDefaultJvmArgs =
                listOf(
                    "-Dsuwayomi.tachidesk.config.server.webUIInterface=electron",
                    // Change this to the installed electron application
                    "-Dsuwayomi.tachidesk.config.server.electronPath=/usr/bin/electron",
                )
        }
    }

    runKtlintCheckOverMainSourceSet {
        mustRunAfter(generateJte)
    }

    compileKotlin {
        dependsOn(":server:server-config-generate:generateSettings")
    }

    processResources {
        dependsOn(":server:server-config-generate:generateSettings")
    }

    processTestResources {
        dependsOn(":server:server-config-generate:generateSettings")
    }
}
