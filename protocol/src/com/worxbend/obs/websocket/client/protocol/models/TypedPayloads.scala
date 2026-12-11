package com.worxbend.obs.websocket.client.protocol.models

import com.worxbend.obs.websocket.client.protocol.*
import com.worxbend.obs.websocket.client.protocol.requests.*
import com.worxbend.obs.websocket.client.protocol.enums.ObsOutputState
import com.worxbend.obs.websocket.client.protocol.events.{
  InputVolumeMeters,
  RecordStateChanged,
  ReplayBufferStateChanged,
  SceneItemTransformChanged,
  SceneListChanged,
  SourceFilterListReindexed,
  StreamStateChanged,
  VirtualcamStateChanged,
}

/** Opt-in typed nested views. Import `TypedPayloads.*`; existing raw catalog payloads remain source-compatible. */
object TypedPayloads:
  extension (payload: GetCanvasListResponse)
    /** Typed `canvases` as [[Canvas]]; Left names the first failing element, `canvases[i]...`. */
    def typedCanvases: Either[ProtocolError, Vector[Canvas]] =
      decodeAll(codec = Canvas.codec, values = payload.canvases, path = "canvases")

  extension (payload: GetSceneListResponse)
    /** Typed `scenes` as [[Scene]]; Left names the first failing element, `scenes[i]...`. */
    def typedScenes: Either[ProtocolError, Vector[Scene]] =
      decodeAll(codec = Scene.codec, values = payload.scenes, path = "scenes")

  extension (payload: GetInputListResponse)
    /** Typed `inputs` as [[Input]]; Left names the first failing element, `inputs[i]...`. */
    def typedInputs: Either[ProtocolError, Vector[Input]] =
      decodeAll(codec = Input.codec, values = payload.inputs, path = "inputs")

  extension (payload: GetSceneItemListResponse)
    /** Typed `sceneItems` as [[SceneItem]]; Left names the first failing element, `sceneItems[i]...`. */
    def typedSceneItems: Either[ProtocolError, Vector[SceneItem]] =
      decodeAll(codec = SceneItem.codec, values = payload.sceneItems, path = "sceneItems")

  extension (payload: GetGroupSceneItemListResponse)
    /** Typed `sceneItems` as [[SceneItem]]; Left names the first failing element, `sceneItems[i]...`. */
    def typedSceneItems: Either[ProtocolError, Vector[SceneItem]] =
      decodeAll(codec = SceneItem.codec, values = payload.sceneItems, path = "sceneItems")

  extension (payload: GetSceneItemTransformResponse)
    /** Typed `sceneItemTransform`; Left carries the failing path under `sceneItemTransform`. */
    def typedSceneItemTransform: Either[ProtocolError, SceneItemTransform] =
      SceneItemTransform.codec.decode(value = payload.sceneItemTransform, path = "sceneItemTransform")

  extension (payload: GetMonitorListResponse)
    /** Typed `monitors` as [[Monitor]]; Left names the first failing element, `monitors[i]...`. */
    def typedMonitors: Either[ProtocolError, Vector[Monitor]] =
      decodeAll(codec = Monitor.codec, values = payload.monitors, path = "monitors")

  extension (payload: GetSourceFilterListResponse)
    /** Typed `filters` as [[Filter]]; Left names the first failing element, `filters[i]...`. */
    def typedFilters: Either[ProtocolError, Vector[Filter]] =
      decodeAll(codec = Filter.codec, values = payload.filters, path = "filters")

  extension (payload: GetOutputListResponse)
    /** Typed `outputs` as [[Output]]; Left names the first failing element, `outputs[i]...`. */
    def typedOutputs: Either[ProtocolError, Vector[Output]] =
      decodeAll(codec = Output.codec, values = payload.outputs, path = "outputs")

  extension (payload: GetSceneTransitionListResponse)
    /** Typed `transitions` as [[Transition]]; Left names the first failing element, `transitions[i]...`. */
    def typedTransitions: Either[ProtocolError, Vector[Transition]] =
      decodeAll(codec = Transition.codec, values = payload.transitions, path = "transitions")

  extension (payload: GetInputPropertiesListPropertyItemsResponse)
    /** Typed `propertyItems` as [[PropertyItem]]; Left names the first failing element, `propertyItems[i]...`. */
    def typedPropertyItems: Either[ProtocolError, Vector[PropertyItem]] =
      decodeAll(codec = PropertyItem.codec, values = payload.propertyItems, path = "propertyItems")

  extension (payload: InputVolumeMeters)
    /** Typed `inputs` as [[InputVolumeMeter]]; Left names the first failing element, `inputs[i]...`. */
    def typedInputs: Either[ProtocolError, Vector[InputVolumeMeter]] =
      decodeAll(codec = InputVolumeMeter.codec, values = payload.inputs, path = "inputs")

  extension (payload: SceneItemTransformChanged)
    /** Typed `sceneItemTransform`; Left carries the failing path under `sceneItemTransform`. */
    def typedSceneItemTransform: Either[ProtocolError, SceneItemTransform] =
      SceneItemTransform.codec.decode(value = payload.sceneItemTransform, path = "sceneItemTransform")

  extension (payload: SceneListChanged)
    /** Typed `scenes` as [[Scene]]; Left names the first failing element, `scenes[i]...`. */
    def typedScenes: Either[ProtocolError, Vector[Scene]] =
      decodeAll(codec = Scene.codec, values = payload.scenes, path = "scenes")

  extension (payload: SourceFilterListReindexed)
    /** Typed `filters` as [[Filter]]; Left names the first failing element, `filters[i]...`. */
    def typedFilters: Either[ProtocolError, Vector[Filter]] =
      decodeAll(codec = Filter.codec, values = payload.filters, path = "filters")

  extension (payload: StreamStateChanged)
    /** Typed `outputState`; total, because unknown states are kept as an open [[ObsOutputState]] value. */
    def typedOutputState: ObsOutputState = ObsOutputState(value = payload.outputState)

  extension (payload: RecordStateChanged)
    /** Typed `outputState`; total, because unknown states are kept as an open [[ObsOutputState]] value. */
    def typedOutputState: ObsOutputState = ObsOutputState(value = payload.outputState)

  extension (payload: ReplayBufferStateChanged)
    /** Typed `outputState`; total, because unknown states are kept as an open [[ObsOutputState]] value. */
    def typedOutputState: ObsOutputState = ObsOutputState(value = payload.outputState)

  extension (payload: VirtualcamStateChanged)
    /** Typed `outputState`; total, because unknown states are kept as an open [[ObsOutputState]] value. */
    def typedOutputState: ObsOutputState = ObsOutputState(value = payload.outputState)

  private def decodeAll[A](
    codec:  ValueCodec[A],
    values: Vector[JsonValue],
    path:   String,
  ): Either[ProtocolError, Vector[A]] =
    ValueCodec.array(element = codec).decode(value = JsonValue.Arr(value = values), path = path)
