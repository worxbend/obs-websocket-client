package com.worxbend.obs.websocket.client.protocol.workflows

import com.worxbend.obs.websocket.client.protocol.*
import com.worxbend.obs.websocket.client.protocol.requests.SetInputSettings

/** An immutable browser-source patch. Unknown existing settings survive mergeInto and OBS overlay mode. */
final class BrowserInputSettings private (val toJson: JsonObject):
  import BrowserInputSettings.{CssKey, FpsCustomKey, FpsKey, HeightKey, RestartWhenActiveKey, ShutdownKey, WidthKey}

  /** Sets `width` and `height`. Left at path `browser.size` unless both are positive. */
  def withSize(width: Int, height: Int): Either[ProtocolError, BrowserInputSettings] =
    if width <= 0 || height <= 0 then
      Left(ProtocolError(path = "browser.size", message = "Dimensions must be positive"))
    else
      Right(
        updated(fields =
          Map(
            WidthKey  -> JsonValue.Num(value = BigDecimal(width)),
            HeightKey -> JsonValue.Num(value = BigDecimal(height)),
          )
        )
      )

  /** Sets a custom `fps` and enables `fps_custom`. Left at path `browser.fps` unless `fps` is positive. */
  def withFrameRate(fps: Int): Either[ProtocolError, BrowserInputSettings] =
    if fps <= 0 then Left(ProtocolError(path = "browser.fps", message = "Frame rate must be positive"))
    else
      Right(
        updated(fields =
          Map(FpsKey -> JsonValue.Num(value = BigDecimal(fps)), FpsCustomKey -> JsonValue.Bool(value = true))
        )
      )

  /** Sets the custom `css` injected into the page. */
  def withCss(css: String): BrowserInputSettings = updated(fields = Map(CssKey -> JsonValue.Str(value = css)))

  /** Sets `shutdown` so OBS unloads the page while the source is hidden. */
  def shutdownWhenHidden: BrowserInputSettings = flag(key = ShutdownKey, enabled = true)

  /** Clears `shutdown` so the page keeps running while the source is hidden. */
  def keepRunningWhenHidden: BrowserInputSettings = flag(key = ShutdownKey, enabled = false)

  /** Sets `restart_when_active` so OBS reloads the page when the scene becomes active. */
  def restartWhenActive: BrowserInputSettings = flag(key = RestartWhenActiveKey, enabled = true)

  /** Clears `restart_when_active` so the page is kept when the scene becomes active. */
  def keepPageWhenActive: BrowserInputSettings = flag(key = RestartWhenActiveKey, enabled = false)

  /** Overlays this patch on `existing`; patch fields win and every other existing field is kept. */
  def mergeInto(existing: JsonObject): JsonObject = JsonObject(fields = existing.fields ++ toJson.fields)

  /** Builds an overlay-mode `SetInputSettings` request for `input`, so OBS keeps unpatched settings; the caller sends
    * it.
    */
  def set(input: InputRef): SetInputSettings =
    SetInputSettings(
      inputName     = input.name,
      inputUuid     = input.uuid,
      inputSettings = toJson,
      overlay       = Field.Value(value = true),
    )

  override def equals(other: Any): Boolean = other match
    case that: BrowserInputSettings => toJson == that.toJson
    case _                          => false

  override def hashCode: Int = toJson.hashCode

  override def toString: String = s"BrowserInputSettings($toJson)"

  private def updated(fields: Map[String, JsonValue]): BrowserInputSettings =
    new BrowserInputSettings(toJson = JsonObject(fields = toJson.fields ++ fields))

  private def flag(key: String, enabled: Boolean): BrowserInputSettings =
    updated(fields = Map(key -> JsonValue.Bool(value = enabled)))

object BrowserInputSettings:
  private val UrlKey: String               = "url"
  private val LocalFileKey: String         = "local_file"
  private val IsLocalFileKey: String       = "is_local_file"
  private val ShutdownKey: String          = "shutdown"
  private val RestartWhenActiveKey: String = "restart_when_active"
  private val WidthKey: String             = "width"
  private val HeightKey: String            = "height"
  private val FpsKey: String               = "fps"
  private val FpsCustomKey: String         = "fps_custom"
  private val CssKey: String               = "css"

  /** A patch that changes nothing and sets no location; start here to patch only other settings (for example
    * `empty.withCss(css).set(input)`), keeping the source's current url or file.
    */
  val empty: BrowserInputSettings = new BrowserInputSettings(toJson = JsonObject.empty)

  /** Starts a patch that loads `url`. Left at path `browser.url` when it is blank. */
  def remote(url: String): Either[ProtocolError, BrowserInputSettings] =
    location(key = UrlKey, isLocalFile = false, value = url)

  /** Starts a patch that loads the local file at `path`. Left at path `browser.local_file` when it is blank. */
  def local(path: String): Either[ProtocolError, BrowserInputSettings] =
    location(key = LocalFileKey, isLocalFile = true, value = path)

  /** Builds a location patch: `key` holds the non-blank `value` and `is_local_file` is set to `isLocalFile`. */
  private def location(key: String, isLocalFile: Boolean, value: String): Either[ProtocolError, BrowserInputSettings] =
    Selector
      .nonBlank(value = value, path = s"browser.$key", message = "Location must not be blank")
      .map: location =>
        new BrowserInputSettings(toJson =
          JsonObject(fields =
            Map(key -> JsonValue.Str(value = location), IsLocalFileKey -> JsonValue.Bool(value = isLocalFile))
          )
        )
