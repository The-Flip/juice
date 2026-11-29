# V2 App

Juice is The Flip's power management system. It needs a better
mobile app interface.

## Users
* Front desk staff - These are paid staff who are mainly responsible for
managing machines, including power. They are busy with many things.
* Maintainers - The volunteers who fix machines will generally be
focusing on one specific machine at a time.
* Administration - People doing administration are interested in broader
and longer views of activity, like power usage and the circuits involved.
* General public - The Flip, as a museum, tries to share as much with the
public as practical. These people will mainly be curious, but some pinball
fans will have more detailed interest.

## Tasks
* Front desk
  * Each day front desk staff turn all the machines on in the morning and
    turn them off at night. This should be easy, but not so easy that people
    have their games interrupted accidentally.
  * During the day, they should easily become aware of which machines have
    abandoned games so they can reboot them. Juice can't tell that for all
    games, so they will also have to find machines by name and reboot them.
  * If a machine has been automatically turned off, they should easily become
    aware of that too.
* Maintainers
  * Maintainers should be able to easily find a specific machine by location or
    name and see the details.
  * Once found they should be able to turn it off, on, or reboot it. They
    should also be able to lock it off or on, so that its state can't be
    changed without someone manually unlocking it.
  * They will look at the history of the machine: overall power usage, graphs
    of the recent and longer term history, stats, and any events.
* Administrators
  * Administrators will look at the history to answer particular questions, like:
    * How much power is being used, both overall and by specific machines?
    * What are the costs by machine and over time?
    * What are the environmental conditions now and over time?
    * When is The Flip busy?
  * They will look at the circuits and power strips involved to plan the
    addition of new machines and machine moves.
  * They will adjust outlet assignments. Maintainers and front desk staff may
  * do this too.
* General public
  * They will poke around various views to see what's going on. They will need
    more explanation than the other audiences.

## Constraints
* To avoid tripping breakers, we turn machines on gradually, not all at
once. This also looks kinda cool.
* Only logged-in users can take action. Beyond that we don't need roles yet.
