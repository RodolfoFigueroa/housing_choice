# D001 — Use Fixed-Horizon Entry Episodes as the Deployment Target

**Status:** Accepted

Potential sites have no purchases, inventory, or built-area history. The closest
observable analogue is the first purchase in a neighborhood. Model v1 therefore trains
on transaction choices but evaluates a candidate-versus-rest outcome throughout the
365 days following that first observation. Episodes without a fully observed horizon
are excluded. Loss is averaged within each episode before it is averaged across
episodes, preventing high-volume neighborhoods from dominating validation.

The first observed purchase is not a known construction or formal launch date. The
model estimates whether the observed features of an entering site help explain its
relative choices among then-active incumbents. It cannot distinguish buyer demand from
the developer and agency process that selected which sites were built.
