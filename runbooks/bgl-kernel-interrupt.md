# Blue Gene/L: compute kernel stops on a memory or program interrupt
Systems: BGL

## Log signs
- data TLB error interrupt
- data storage interrupt
- program interrupt: <*>
- instruction address: <*> and data address: <*>
- rts: kernel terminated for reason <*>
- rts panic! - stopping execution
- machine state register, exception syndrome register, floating point register dumps

## What it means
A processor stopped the running program because of an address it may not use: no translation
for it (TLB error) or no right to it (storage interrupt). The kernel then prints the
registers, so one failure gives a long run of FATAL lines. "rts: kernel terminated" is the
end of that run, not a separate problem.

## Likely causes
- A bug in the application, such as a wrong pointer; then all nodes of one job fail together.
- A faulty node, when the same node fails with different jobs.
- A message header or packet that arrived damaged, when the line says "bad message header".

## Next steps
1. Take the first interrupt line; the register lines after it only describe it.
2. Check whether the failing nodes belong to one job (application) or repeat over jobs (node).
3. For an application, give its owner the instruction address to look up in the program.
4. For a repeating node, take it out of service and run the hardware diagnostics.
