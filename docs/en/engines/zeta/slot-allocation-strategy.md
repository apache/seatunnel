---
sidebar_position: 15
---

# Slot Allocation Strategy

Slot allocation strategy is an important part of SeaTunnel Engine, which determines how SeaTunnel Engine allocates tasks to different slots. The slot allocation strategy is a configurable component, and users can configure the slot allocation strategy according to their needs.

**Configuration method:**

Set the parameter `slot-allocate-strategy`, optional values are `RANDOM`, `SYSTEM_LOAD`, `SLOT_RATIO`.

Example:

```yaml
seatunnel:
  engine:
    slot-service:
      slot-allocate-strategy: RANDOM
```

## RANDOM (default value)

The random allocation strategy is the default slot allocation strategy of SeaTunnel Engine, which randomly allocates tasks to different slots.

## SYSTEM_LOAD

The system load strategy allocates slots based on the system load, dynamically adjusting the slot allocation according to the system load.

### 1. **Design of time weight**

Time weight reflects the impact of time on scheduling priority:

- Recent data is given higher weight, and historical data gradually decays.

- Using the distribution $4, 2, 2, 1, 1$ and normalizing it, the time weight for each statistic is:

  $$ \text{Time weight ratio} = \frac{\text{Current weight}}{10} $$

> When the cluster is just started and there are less than 5 data points, normalization is done separately, and the calculation formula will be dynamically adjusted, which will not be elaborated here.

### 2. **Resource utilization calculation**

Evaluate the idle rate of CPU and memory resources comprehensively according to the weight:

$$ \text{Resource idle rate} = \frac{(1 - \text{CPU utilization}) \cdot \text{CPU weight} + (1 - \text{Memory utilization}) \cdot \text{Memory weight}}{\text{CPU weight} + \text{Memory weight}} $$

- $(1 - \text{CPU utilization})$ and $(1 - \text{Memory utilization})$ in the formula are idle rates.

- The weights of CPU and memory can be adjusted according to specific needs (e.g., $0.6$ and $0.4$), flexibly adapting to different scenarios.

### 3. **Time decay and scheduling priority formula**

After introducing time weight decay, the formula for calculating scheduling priority is:

$$
\text{Comprehensive resource idle rate} = \sum_{i=1}^{5} \left( \frac{(1 - \text{CPU utilization}_i) \cdot \text{CPU weight} + (1 - \text{Memory utilization}_i) \cdot \text{Memory weight}}{\text{CPU weight} + \text{Memory weight}} \cdot \text{Time weight}_i \right)
$$

### 4. **Dynamic adjustment of resource idle rate for slot allocation**

A job can request several slots between load reports. `SYSTEM_LOAD` uses one resource estimate per slot for each worker during an allocation round.

Workers without load samples have the lowest priority. The following rules apply when a job first selects a worker.

- With no assigned slots, the estimate is 0.1 (10%), even if the first load sample arrives between slot requests.
- With assigned slots but no load samples, the scheduler waits for the first sample to estimate usage. It uses the slot count at the first selection and applies the estimate to all slots already allocated in this round.
- With both assigned slots and load samples, the estimate is `(1 - idle rate) / number of assigned slots`, rounded to two decimal places.

For subsequent selections in the same round, the scheduler adjusts the worker's current idle rate using the number of slots already assigned to this job on this worker.

$$
\text{Adjusted idle rate} = \text{Current idle rate} - \text{Slots assigned to this job} \times \text{Estimated usage per slot}
$$

For example, if the idle rate stays at 0.80 and the estimate is 0.10, the adjusted idle rate is 0.70 after one slot and 0.60 after two. Each job tracks its own assignments.

### 5. **Introduction of balance factor**

Only dynamically adjusting the resource idle rate through slot allocation may also have errors. We introduce a balance factor based on the number of slots to measure the current load status of the node and avoid over-concentration of scheduling resource allocation:

> This number can be counted in real-time to optimize the scheduling priority indicator.

$$
\text{BalanceFactor}_i = 1 - \frac{S_{\text{used},i}}{S_{\text{total},i}}
$$

- $S_{\text{used},i}$: Number of slots allocated to node $i$.
- $S_{\text{total},i}$: Total number of slots of node $i$.

Adjust the scheduling priority through the balance factor:

$$
W_i = \alpha \cdot \text{Idle rate after slot allocation}_i + \beta \cdot \text{BalanceFactor}_i
$$

**Parameter meaning**:
- $\alpha$: Weight focusing on resource utilization: 0.7
- $\beta$: Weight of the balance factor to prevent single-point overload: 0.3

### 6. **Dynamic adjustment logic**

- Collect CPU and memory utilization regularly, maintaining the most recent 5 statistics.
- Dynamically update weights for the same task, gradually decaying old data.
- Dynamic balance based on slot usage.

> Explanation:
> For example, if we have two nodes and need to allocate 10 slots, A has 10 idle slots, and B has 20 idle slots. After calculating the weights of the 10 slots through steps 4 and 5, the weights of node A are higher than those of node B.
> Then we still think that node A should allocate resources. This may be because the slot configuration of node B in the cluster is not optimal (the slot configuration of the worker node is too small).

## SLOT_RATIO

The slot ratio strategy schedules based on the slot usage rate, with higher priority given to slots with lower usage rates.

**Calculation logic**:

1. Get the total number of slots of the worker.
2. Get the number of unallocated slots.
3. Usage rate = (Total number of slots - Number of unallocated slots) / Total number of slots.

Within an allocation round, the strategy counts both the slots already occupied when it first sees a worker and the slots selected for the job since then. This also applies when only one worker is eligible for the first request.
