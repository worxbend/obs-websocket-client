package com.worxbend.obs.websocket.client.server

import ch.qos.logback.classic.spi.ILoggingEvent
import scala.jdk.CollectionConverters.*

/** Attaches a temporary Logback appender to one logger so suites can assert redacted log output. */
private[server] object LogCapture:
  /** Feeds every formatted message from `loggerClass` to `onMessage` while `body` runs, then detaches. */
  def withLogListener[A](loggerClass: Class[?])(onMessage: String => Unit)(body: => A): A =
    val logger   = org.slf4j.LoggerFactory.getLogger(loggerClass).asInstanceOf[ch.qos.logback.classic.Logger]
    val appender = new ch.qos.logback.core.AppenderBase[ILoggingEvent]:
      override def append(event: ILoggingEvent): Unit = onMessage(event.getFormattedMessage)
    appender.setContext(logger.getLoggerContext)
    appender.start()
    logger.addAppender(appender)
    try body
    finally
      val _ = logger.detachAppender(appender)
      appender.stop()

  /** Runs `body` and returns its result with every message `loggerClass` logged meanwhile, in order. */
  def withCapturedLogs[A](loggerClass: Class[?])(body: => A): (A, Vector[String]) =
    val messages                      = java.util.concurrent.ConcurrentLinkedQueue[String]()
    def record(message: String): Unit =
      val _ = messages.add(message)
    val result = withLogListener(loggerClass = loggerClass)(record)(body)
    (result, messages.asScala.toVector)
