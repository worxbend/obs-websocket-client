package com.worxbend.obs.websocket.client.server

import com.worxbend.obs.websocket.client.{ObsConfig, PasswordProvider}
import pureconfig.ConfigReader

final private[server] case class ObsSettings(url: String, password: Option[Sensitive]) derives ConfigReader:
  def clientConfig: ObsConfig =
    ObsConfig(uri = url, passwordProvider = PasswordProvider.fixedNonBlank(value = password.map(_.value)))

  /** Mirrors `ObsConfig.toString`: userinfo, query and fragment never render, nor does the password. */
  override def toString: String =
    s"ObsSettings(url=$safeUrl, password=${if effectivePassword.isDefined then "<set>" else "<unset>"})"

  /** Renders `<set>` only when `PasswordProvider.fixedNonBlank` would authenticate: a blank password means none. */
  private def effectivePassword: Option[String] = password.map(_.value).filter(_.trim.nonEmpty)

  private def safeUrl: String = ObsConfig.redactedUri(uri = url)
