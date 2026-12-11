package com.worxbend.obs.websocket.client.protocol.workflows

import com.worxbend.obs.websocket.client.protocol.*
import com.worxbend.obs.websocket.client.protocol.requests.SetInputVolume

/** OBS input volume in dB, restricted to the protocol's inclusive [-100, 26] range. */
final class Decibels private (val value: BigDecimal):
  /** The linear amplitude 10^(value/20). Always within the multiplier's valid range, so it cannot fail. */
  def multiplier: VolumeMultiplier = VolumeMultiplier.fromDecibels(value = this)

  /** Builds a `SetInputVolume` request that sets `inputVolumeDb` for `input`; the caller sends it. */
  def set(input: InputRef): SetInputVolume =
    SetInputVolume(inputName = input.name, inputUuid = input.uuid, inputVolumeDb = Field.Value(value = value))

  override def equals(other: Any): Boolean = other match
    case that: Decibels => value == that.value
    case _              => false

  override def hashCode: Int = value.hashCode

  override def toString: String = s"Decibels($value)"

object Decibels:
  private[workflows] val Min: BigDecimal = BigDecimal(-100)
  private[workflows] val Max: BigDecimal = BigDecimal(26)

  /** Validates `value`. Left at path `inputVolumeDb` when it lies outside [-100, 26]. */
  def apply(value: BigDecimal): Either[ProtocolError, Decibels] =
    if value < Min || value > Max then
      Left(ProtocolError(path = "inputVolumeDb", message = s"Must be between $Min and $Max"))
    else Right(new Decibels(value = value))
