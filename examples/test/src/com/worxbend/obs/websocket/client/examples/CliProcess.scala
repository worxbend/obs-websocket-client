package com.worxbend.obs.websocket.client.examples

import java.io.File
import java.nio.file.{Files, Paths}
import java.util.concurrent.TimeUnit

/** Runs an example CLI in a child JVM, so tests can observe the real process exit status. */
object CliProcess:
  private val ExitBudgetSeconds    = 15L
  private val CleanupBudgetSeconds = 5L

  /** Run `mainClass` with `args` and return its exit status and combined stdout/stderr. */
  def runMain(mainClass: String, args: String*): (Int, String) =
    val output     = Files.createTempFile("obs-cli-exit", ".log")
    val executable = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    try
      val command = Vector(executable, "-cp", runtimeClasspath, mainClass) ++ args
      val process = new ProcessBuilder(command*)
        .redirectErrorStream(true)
        .redirectOutput(output.toFile)
        .start()
      try
        if !process.waitFor(ExitBudgetSeconds, TimeUnit.SECONDS) then
          throw new AssertionError("CLI process did not terminate within its test budget")
        (process.exitValue(), Files.readString(output))
      finally
        val _ = process.destroyForcibly()
        val _ = process.waitFor(CleanupBudgetSeconds, TimeUnit.SECONDS)
    finally Files.delete(output)

  private def runtimeClasspath: String =
    val loaders = Iterator
      .iterate(Option(getClass.getClassLoader))(_.flatMap(loader => Option(loader.getParent)))
      .takeWhile(_.nonEmpty)
      .flatMap(_.iterator)
    val urls = loaders
      .collect { case loader: java.net.URLClassLoader => loader }
      .flatMap(_.getURLs)
      .map(url => Paths.get(url.toURI).toString)
    // java.class.path is the fallback for classloader setups with no URLClassLoader in the chain
    // (some build-tool test runners); there it carries the full test classpath instead.
    (urls ++ System.getProperty("java.class.path").split(File.pathSeparator)).toVector.distinct
      .mkString(File.pathSeparator)
