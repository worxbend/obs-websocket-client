package com.worxbend.obs.websocket.client.protocol

import com.worxbend.obs.websocket.client.protocol.requests.{
  GetSceneItemId,
  GetSceneItemList,
  SetCurrentPreviewScene,
  SetCurrentProgramScene,
  SetSceneItemEnabled,
}

/** Exactly one validated scene selector. Pass `name` and `uuid` to the generated request fields. */
final class SceneRef private (val name: Field[String], val uuid: Field[String]):
  /** Builds a request to select this scene for program output; sending it is the caller's responsibility. */
  def setProgram(): SetCurrentProgramScene = SetCurrentProgramScene(sceneName = name, sceneUuid = uuid)

  /** Builds a request to select this scene for preview output; sending it is the caller's responsibility. */
  def setPreview(): SetCurrentPreviewScene = SetCurrentPreviewScene(sceneName = name, sceneUuid = uuid)

  /** Builds a request listing this scene's items; sending it is the caller's responsibility. */
  def items: GetSceneItemList = GetSceneItemList(sceneName = name, sceneUuid = uuid)

  /** Builds a request to look up `sourceName` in this scene; sending it is the caller's responsibility. */
  def findItem(sourceName: String, searchOffset: Field[BigDecimal] = Field.Missing): GetSceneItemId =
    GetSceneItemId(sceneName = name, sceneUuid = uuid, sourceName = sourceName, searchOffset = searchOffset)

  /** Builds a request to enable `item` in this scene; sending it is the caller's responsibility. */
  def show(item: SceneItemId): SetSceneItemEnabled =
    SetSceneItemEnabled(sceneName = name, sceneUuid = uuid, sceneItemId = item.value, sceneItemEnabled = true)

  /** Builds a request to disable `item` in this scene; sending it is the caller's responsibility. */
  def hide(item: SceneItemId): SetSceneItemEnabled =
    SetSceneItemEnabled(sceneName = name, sceneUuid = uuid, sceneItemId = item.value, sceneItemEnabled = false)

  /** Two references are equal when they select the same field with the same value. */
  override def equals(other: Any): Boolean = other match
    case that: SceneRef => name == that.name && uuid == that.uuid
    case _              => false

  override def hashCode: Int = (name, uuid).##

  override def toString: String = s"SceneRef($name, $uuid)"

object SceneRef:
  /** Selects by name; returns a `ProtocolError` at `sceneName` when `value` is blank. */
  def byName(value: String): Either[ProtocolError, SceneRef] =
    Selector
      .name(value = value, path = "sceneName")
      .map(name => new SceneRef(name = Field.Value(value = name), uuid = Field.Missing))

  /** Selects by UUID; returns a `ProtocolError` at `sceneUuid` when `value` is blank. */
  def byUuid(value: String): Either[ProtocolError, SceneRef] =
    Selector
      .uuid(value = value, path = "sceneUuid")
      .map(uuid => new SceneRef(name = Field.Missing, uuid = Field.Value(value = uuid)))
