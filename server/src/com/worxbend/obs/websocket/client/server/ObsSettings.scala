package com.worxbend.obs.websocket.client.server

import com.worxbend.obs.websocket.client.{ObsConfig, PasswordProvider}
import pureconfig.ConfigReader

final private[server] case class ObsSettings(url: String, password: Option[Sensitive]) derives ConfigReader:
  def clientConfig: ObsConfig =
    ObsConfig(uri = url, passwordProvider = PasswordProvider.fixedNonBlank(value = password.map(_.value)))

  /** Mirrors `ObsConfig.toString`: userinfo, query and fragment never render, nor does the password. */
  override def toString: String =
    s"ObsSettings(url=$safeUrl, password=${if passwordSet then "<set>" else "<unset>"})"

  /** Renders `<set>` only when the client would authenticate; asks the pure fixed provider, so blank means unset. */
  private def passwordSet: Boolean = clientConfig.passwordProvider.password().exists(_.isDefined)

  private def safeUrl: String = ObsConfig.redactedUri(uri = url)
