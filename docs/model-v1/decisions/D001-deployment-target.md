# D001 — Use Development Launches as the Deployment Target

**Status:** Accepted

Potential sites have no purchases, inventory, or built-area history. The closest
observable analogue is the first purchase in a development. Model v1 therefore trains
on transaction choices but evaluates portable utility once per observed development at
its launch date. This avoids allowing high-volume developments to dominate validation.

The consequence is that the model estimates whether a launched site's observed
features rank attractively among then-active incumbents. It cannot distinguish buyer
demand from the developer and agency process that selected which sites were built.
