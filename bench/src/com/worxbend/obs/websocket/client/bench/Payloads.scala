package com.worxbend.obs.websocket.client.bench

import com.worxbend.obs.websocket.client.protocol.{Protocol, WireMessage}

/** Deterministic synthetic payloads shared by the benchmarks. No randomness, so every fork measures identical input. */
private[bench] object Payloads:
  /** ~50 chars: a minimal OBS handshake-shaped message. */
  val shortAscii: String = """{"op":0,"d":{"rpcVersion":1,"eventSubscriptions":33}}"""

  /** ~1-2 KB: an OBS-shaped JSON message with nested event data. */
  val obsMessage: String =
    val sceneItem = (id: Int) =>
      s"""{"sceneItemId":$id,"sceneItemEnabled":true,"sceneItemIndex":${id % 8},"sourceName":"capture-$id"}"""
    val items = (1 to 12).map(sceneItem).mkString(",")
    s"""{"op":5,"d":{"eventType":"SceneItemEnableStateChanged","eventIntent":4,"eventData":{"sceneName":"main","sceneItems":[$items],"batchId":"a1b2c3d4e5f6","obsWebSocketVersion":"5.6.3","platform":"linux"}}}"""

  private val LargeAsciiBytes: Int = 64 * 1024

  /** ~64 KiB of ASCII, standing in for a large batched event. */
  val largeAscii: String =
    val chunk   = s"""{"key":"value","nested":{"list":[1,2,3,4,5],"flag":false},"padding":"${"x" * 96}"},"""
    val builder = new StringBuilder(LargeAsciiBytes + 16)
    builder.append('[')
    while builder.length < LargeAsciiBytes do builder.append(chunk)
    builder.append("null]").toString

  /** Multi-byte-heavy text: CJK (3-byte UTF-8) and emoji (4-byte surrogate pairs). */
  val cjkEmoji: String =
    val unit = "配信シーン切替🎥録画開始🔴チャット通知💬"
    s"""{"events":"${unit * 64}"}"""

/** Decodes a benchmark fixture, failing setup with the decode error instead of an opaque `None.get`. */
private[bench] def decoded(text: String): WireMessage =
  required(result = Protocol.decode(text = text), what = "fixture must decode")

/** Unwraps a benchmark setup result, failing setup with the carried error instead of a bare `isRight` check. */
private[bench] def required[E, A](result: Either[E, A], what: String): A =
  result.fold(error => throw new IllegalStateException(s"$what: $error"), identity)

/** Resolves a JMH `@Param` value to its fixture, failing setup on a value with no fixture. */
private[bench] def fixture[A](parameter: String, value: String)(choices: (String, A)*): A =
  choices
    .collectFirst { case (`value`, chosen) => chosen }
    .getOrElse(throw new IllegalArgumentException(s"unknown $parameter: $value"))

/** Deterministic obs-websocket 5.x frames. No randomness: every fork sees identical input. */
private[bench] object Frames:
  val event: String =
    """{"op":5,"d":{"eventType":"CurrentProgramSceneChanged","eventIntent":4,"eventData":{"sceneName":"main","sceneUuid":"2b8a4c6e-0f1d-4e2a-9b3c-5d7e9f1a3b5c"}}}"""

  val response: String =
    """{"op":7,"d":{"requestType":"GetVersion","requestId":"req-42","requestStatus":{"result":true,"code":100},"responseData":{"obsVersion":"31.0.0","obsWebSocketVersion":"5.6.3","rpcVersion":1,"platform":"linux","availableRequests":["GetVersion","GetStats","GetSceneList"]}}}"""

  /** 64 inputs, two channels each: the high-rate meter event (50 ms default cadence). */
  val meters: String =
    val input = (index: Int) =>
      val level = s"[0.${index % 10}25,0.${index % 10}5,0.${index % 10}75]"
      f"""{"inputName":"mic-$index","inputUuid":"00000000-0000-4000-8000-$index%012d","inputLevelsMul":[$level,$level]}"""
    val inputs = (0 until 64).map(input).mkString("[", ",", "]")
    s"""{"op":5,"d":{"eventType":"InputVolumeMeters","eventIntent":65536,"eventData":{"inputs":$inputs}}}"""
