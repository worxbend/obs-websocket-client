package com.worxbend.obs.websocket.client.protocol.workflows

import com.worxbend.obs.websocket.client.protocol.*
import com.worxbend.obs.websocket.client.protocol.requests.SetInputVolume

/** OBS input linear amplitude, restricted to the protocol's inclusive [0, 20] range. */
final class VolumeMultiplier private (val value: BigDecimal):
  /** Converts to decibels with 20·log10. Zero represents silence and has no finite dB value; values below 0.00001 are
    * under the -100 dB floor. The documented multiplier ceiling of 20 converts to ≈26.02 dB, marginally above the OBS
    * dB ceiling of 26, so the result saturates at 26 dB: every valid multiplier maps onto a valid dB value instead of
    * failing conversion at the top of its documented range.
    */
  def decibels: Either[ProtocolError, Decibels] =
    if value == VolumeMultiplier.Min then
      Left(ProtocolError(path = "inputVolumeMul", message = "Silence has no finite decibel value"))
    else if value < VolumeMultiplier.DecibelFloorMultiplier then
      Left(ProtocolError(path = "inputVolumeMul", message = "Volume is below the supported decibel range"))
    else
      Decibels(value =
        BigDecimal(math.min(VolumeMultiplier.DecibelFactor * math.log10(value.toDouble), Decibels.Max.toDouble))
      )

  /** Builds a `SetInputVolume` request that sets `inputVolumeMul` for `input`; the caller sends it. */
  def set(input: InputRef): SetInputVolume =
    SetInputVolume(inputName = input.name, inputUuid = input.uuid, inputVolumeMul = Field.Value(value = value))

  override def equals(other: Any): Boolean = other match
    case that: VolumeMultiplier => value == that.value
    case _                      => false

  override def hashCode: Int = value.hashCode

  override def toString: String = s"VolumeMultiplier($value)"

object VolumeMultiplier:
  private val Min: BigDecimal    = BigDecimal(0)
  private val Max: BigDecimal    = BigDecimal(20)
  private val DecibelFactor: Int = 20

  /** Equals 10^(Decibels.Min / 20): the smallest multiplier with a dB value inside the supported range. */
  private val DecibelFloorMultiplier: BigDecimal = BigDecimal(10).pow((Decibels.Min / DecibelFactor).toIntExact)

  /** Validates `value`. Left at path `inputVolumeMul` when it lies outside [0, 20]. */
  def apply(value: BigDecimal): Either[ProtocolError, VolumeMultiplier] =
    if value < Min || value > Max then
      Left(ProtocolError(path = "inputVolumeMul", message = s"Must be between $Min and $Max"))
    else Right(new VolumeMultiplier(value = value))

  private[workflows] def fromDecibels(value: Decibels): VolumeMultiplier =
    new VolumeMultiplier(value = BigDecimal(math.pow(10, value.value.toDouble / DecibelFactor)))
