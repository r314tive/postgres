/* Internal interface between execAmi.c and execContextProfile.c. */
#ifndef RESCAN_INTERNAL_H
#define RESCAN_INTERNAL_H

#include "nodes/execnodes.h"

extern void ExecReScanProfile(PlanState *node);
extern void ExecReScanImpl(PlanState *node);

#endif
