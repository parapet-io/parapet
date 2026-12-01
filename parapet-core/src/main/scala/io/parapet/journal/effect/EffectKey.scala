package io.parapet.journal.effect

import io.parapet.Codec

final case class EffectKey(deliverySeq: Long, path: List[PathSegment]) derives Codec {
  def append(seg: PathSegment): EffectKey = EffectKey(deliverySeq, path :+ seg)

  override def toString: String = s"($deliverySeq, ${path.mkString("/")})"
}

final case class PathSegment(id: Int, kind: PathSegment.Kind) derives Codec {
  override def toString: String = s"$kind[$id]"
}

object PathSegment:
  // Cases are encoded by ordinal, so new cases are only appended.
  enum Kind derives Codec:
    case Suspend, Async, Race, RaceLeft, RaceRight, Fork
