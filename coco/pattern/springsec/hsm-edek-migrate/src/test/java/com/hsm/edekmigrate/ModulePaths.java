package com.hsm.edekmigrate;

import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Test files are found from this module's folder (the one with its {@code pom.xml}),
 * never from the current directory, so a test reads and writes the same files whether
 * it runs under Maven, an IDE, or from any other folder.
 *
 * <p>The folder is found from where the test class was compiled ({@code target/test-classes},
 * or Gradle's {@code build/classes/java/test}), walking up to the first folder with a
 * {@code pom.xml} or Gradle build file. Failing that, Maven's {@code basedir} property,
 * and only then the current directory.
 *
 * <p>Each module has its own copy (same code, its own package): there is no shared
 * test-support module.
 */
public final class ModulePaths {

    private static final int MAX_LEVELS = 6;

    private ModulePaths() {
    }

    /** This module's folder, absolute. {@code anyTestClass} is any class of this module's tests. */
    public static Path module(Class<?> anyTestClass) {
        Path fromClasses = fromCompiledClasses(anyTestClass);
        if (fromClasses != null) {
            return fromClasses;
        }
        String basedir = System.getProperty("basedir");
        if (basedir != null && !basedir.isBlank() && isModule(Path.of(basedir))) {
            return Path.of(basedir).toAbsolutePath().normalize();
        }
        return Path.of("").toAbsolutePath();
    }

    /** {@code first}/{@code more} resolved against this module's folder, normalized ({@code ..} allowed). */
    public static Path resolve(Class<?> anyTestClass, String first, String... more) {
        return module(anyTestClass).resolve(Path.of(first, more)).normalize();
    }

    private static Path fromCompiledClasses(Class<?> c) {
        try {
            var source = c.getProtectionDomain().getCodeSource();
            if (source == null) {
                return null;
            }
            Path dir = Path.of(source.getLocation().toURI()).toAbsolutePath().normalize();
            for (int i = 0; dir != null && i < MAX_LEVELS; i++, dir = dir.getParent()) {
                if (isModule(dir)) {
                    return dir;
                }
            }
        } catch (URISyntaxException | SecurityException | IllegalArgumentException e) {
            // fall through to basedir / current directory
        }
        return null;
    }

    private static boolean isModule(Path dir) {
        return Files.isRegularFile(dir.resolve("pom.xml"))
                || Files.isRegularFile(dir.resolve("build.gradle"))
                || Files.isRegularFile(dir.resolve("build.gradle.kts"));
    }
}
