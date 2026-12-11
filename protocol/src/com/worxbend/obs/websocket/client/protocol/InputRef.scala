package com.worxbend.obs.websocket.client.protocol

import com.worxbend.obs.websocket.client.protocol.requests.*

/** Exactly one validated input selector. Pass `name` and `uuid` to the generated request fields. */
final class InputRef private (val name: Field[String], val uuid: Field[String]):
  /** Builds a request for this input's settings; sending it is the caller's responsibility. */
  def settings: GetInputSettings = GetInputSettings(inputName = name, inputUuid = uuid)

  /** Builds a request that mutes this input; sending it is the caller's responsibility. */
  def mute: SetInputMute = SetInputMute(inputName = name, inputUuid = uuid, inputMuted = true)

  /** Builds a request that unmutes this input; sending it is the caller's responsibility. */
  def unmute: SetInputMute = SetInputMute(inputName = name, inputUuid = uuid, inputMuted = false)

object InputRef:
  /** Selects by name; returns a `ProtocolError` at `inputName` when `value` is blank. */
  def byName(value: String): Either[ProtocolError, InputRef] =
    Selector
      .nonBlank(value = value, path = "inputName", message = "Name must not be blank")
      .map(name => new InputRef(name = Field.Value(value = name), uuid = Field.Missing))

  /** Selects by UUID; returns a `ProtocolError` at `inputUuid` when `value` is blank. */
  def byUuid(value: String): Either[ProtocolError, InputRef] =
    Selector
      .nonBlank(value = value, path = "inputUuid", message = "UUID must not be blank")
      .map(uuid => new InputRef(name = Field.Missing, uuid = Field.Value(value = uuid)))
