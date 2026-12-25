# Blue Gene/L: hardware fault on a node, link or power supply
Systems: BGL

## Log signs
- machine check interrupt, machine check: i-fetch, DDR machine check register
- parity error in <*>, L2 dcache unit <*> parity error
- Power Good signal deactivated: <*> A service action may be required.
- Power deactivated: <*>, power module <*> is not accessible
- Link PGOOD error latched on link card, Temperature Over Limit on link card
- rts tree/torus link training failed, Error receiving packet on tree network
- Can not get assembly information for node card
- problem communicating with service card, idoproxy communication failure: socket closed

## What it means
The machine reports a fault of its own: a memory or cache error that could not be corrected,
a lost power supply, a link between nodes that does not come up, or a card that the control
system cannot reach. Lines at INFO that say an error was "detected and corrected" are not
this problem.

## Likely causes
- A failing node, link card, cable or power module.
- Cooling or power trouble in one rack, when several cards report it together.
- Planned service work, when cards become unreachable and come back in order.

## Next steps
1. Check whether a service action was planned at that time.
2. Group the lines by location: one card points to that part, a whole rack to power or cooling.
3. Take the part out of service, move its jobs away and run the diagnostics.
4. Replace the part if the fault returns after a restart.
