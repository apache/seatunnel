/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { Graph, Path, Cell } from '@antv/x6'
import { Selection } from '@antv/x6-plugin-selection'
import { register } from '@antv/x6-vue-shape'
import { defineComponent, onMounted, onUnmounted, ref, watch, type PropType } from 'vue'
import './index.scss'
import type { Job, JobStatus, Vertex } from '@/service/job/types'
import type { RealtimeEdgePoint, RealtimeVertexPoint } from '@/service/realtime-metrics'

interface NodeStatus {
  id: number
  status: JobStatus
  label?: string
  vertexType?: string
  busyRatio?: number
  dimmed?: boolean
  bottleneck?: boolean
  shared?: boolean
  lagText?: string
  lagTone?: 'error' | 'warning' | 'success' | 'muted'
}

export interface DagSourceLagBadge {
  text: string
  tone: 'error' | 'warning' | 'success' | 'muted'
}

export interface DagEdgeInfo {
  edgeId: string
  pipelineId: string
  inputVertexId: number
  targetVertexId: number
  metrics?: RealtimeEdgePoint
}

const busyColorFromRatio = (ratio?: number) => {
  const r = Math.max(0, Math.min(1, ratio || 0))
  if (r >= 0.8) return '#ff4d4f'
  if (r >= 0.5) return '#fa8c16'
  if (r >= 0.2) return '#fadb14'
  if (r > 0) return '#52c41a'
  return '#C2C8D5'
}

const AlgoNode = (props: any) => {
  const { node } = props
  const data = node?.getData() as NodeStatus
  const { label, status, busyRatio, dimmed, bottleneck, shared, lagText, lagTone } = data
  const style = `--busy-color:${busyColorFromRatio(busyRatio)};`
  const classes = [
    'node',
    status,
    dimmed ? 'dag-node-dimmed' : '',
    bottleneck ? 'dag-node-bottleneck' : ''
  ]
    .filter(Boolean)
    .join(' ')
  return (
    <div class={classes} style={style}>
      <span class="label" title={label}>
        {label}
      </span>
      <span class="node-badges">
        {lagText ? (
          <span class={`node-badge node-badge-lag-${lagTone || 'muted'}`}>{lagText}</span>
        ) : null}
        {shared ? <span class="node-badge node-badge-shared">Shared</span> : null}
        {bottleneck ? <span class="node-badge node-badge-bottleneck">Bottleneck</span> : null}
      </span>
    </div>
  )
}

const nodeWidth = 300
register({
  shape: 'dag-node',
  width: nodeWidth,
  height: 36,
  component: AlgoNode,
  ports: {
    groups: {
      left: {
        position: 'left',
        attrs: {
          circle: {
            r: 4,
            magnet: true,
            stroke: '#C2C8D5',
            strokeWidth: 1,
            fill: '#fff'
          }
        }
      },
      right: {
        position: 'right',
        attrs: {
          circle: {
            r: 4,
            magnet: true,
            stroke: '#C2C8D5',
            strokeWidth: 1,
            fill: '#fff'
          }
        }
      }
    }
  }
})

Graph.registerEdge(
  'dag-edge',
  {
    inherit: 'edge',
    attrs: {
      line: {
        stroke: '#C2C8D5',
        strokeWidth: 1,
        targetMarker: null
      }
    }
  },
  true
)

Graph.registerConnector(
  'algo-connector',
  (s, e) => {
    const offset = 4
    const delta = Math.abs(e.x - s.x)
    const control = Math.floor((delta / 3) * 2)

    const v1 = { y: s.y, x: s.x + offset + control }
    const v2 = { y: e.y, x: e.x - offset - control }

    return Path.normalize(
      `M ${s.x} ${s.y}
       L ${s.x + offset} ${s.y}
       C ${v1.x} ${v1.y} ${v2.x} ${v2.y} ${e.x - offset} ${e.y}
       L ${e.x} ${e.y}
      `
    )
  },
  true
)

export default defineComponent({
  props: {
    job: {
      type: Object as PropType<Job>,
      required: true
    },
    focusedId: {
      type: Number,
      required: true
    },
    onNodeClick: {
      type: Function as PropType<(vertex?: Vertex) => void>,
      required: true
    },
    onEdgeClick: {
      type: Function as PropType<(edge?: DagEdgeInfo) => void>,
      required: true
    },
    realtimeEdgeStats: {
      type: Object as PropType<Record<number, RealtimeEdgePoint>>,
      required: false
    },
    realtimeVertexStats: {
      type: Object as PropType<Record<number, RealtimeVertexPoint>>,
      required: false
    },
    realtimeTick: {
      type: Number,
      required: false
    },
    focusedPathVertexIds: {
      type: Array as PropType<number[]>,
      required: false
    },
    bottleneckVertexId: {
      type: Number as PropType<number | null>,
      required: false
    },
    sharedVertexIds: {
      type: Array as PropType<number[]>,
      required: false
    },
    sourceLagBadges: {
      type: Object as PropType<Record<number, DagSourceLagBadge>>,
      required: false
    }
  },
  setup(props) {
    let focusedId = 0
    let graph: Graph
    let styleTimer: number | undefined
    const graphContainerRef = ref<HTMLDivElement | null>(null)
    let resizeObserver: ResizeObserver | undefined
    let userHasZoomed = false

    const edgeColor = (bpRatio?: number) => {
      const bp = bpRatio || 0
      if (bp >= 0.5) return '#ff4d4f'
      if (bp >= 0.2) return '#fa8c16'
      if (bp >= 0.05) return '#fadb14'
      if (bp > 0) return '#52c41a'
      return '#C2C8D5'
    }

    const edgeWidth = (fillRatio?: number) => {
      const r = Math.max(0, Math.min(1, fillRatio || 0))
      return 1 + Math.round(r * 4)
    }

    const busyRatioOf = (vertexType?: string, latest?: RealtimeVertexPoint) => {
      if (!latest) return 0
      if (vertexType === 'source') return latest.sourceReadRatio
      if (vertexType === 'transform') return latest.transformBusyRatio
      if (vertexType === 'sink') return latest.sinkBusyRatio
      return 0
    }

    const setNodeBusyColorVar = (node: Cell) => {
      if (!graph) return
      const data = (node.getData() || {}) as NodeStatus
      const view = graph.findViewByCell(node as any) as any
      const container: Element | undefined = view?.container
      const el = container?.querySelector?.('.node') as HTMLElement | undefined
      if (!el) return
      el.style.setProperty('--busy-color', busyColorFromRatio(data.busyRatio))
    }

    const updateEdgeStyles = () => {
      if (!graph) return
      const focusedSet =
        props.focusedPathVertexIds && props.focusedPathVertexIds.length > 0
          ? new Set(props.focusedPathVertexIds)
          : null
      const edges = graph.getEdges()
      edges.forEach((edge) => {
        const data = (edge.getData() || {}) as DagEdgeInfo
        const latest = props.realtimeEdgeStats?.[data.targetVertexId]
        const onFocusedPath =
          !focusedSet || (focusedSet.has(data.inputVertexId) && focusedSet.has(data.targetVertexId))
        edge.attr('line/opacity', onFocusedPath ? 1 : 0.2)
        if (!latest) {
          edge.attr('line/stroke', edgeColor(0))
          edge.attr('line/strokeWidth', 1)
          edge.setData({ ...data, metrics: undefined })
          return
        }
        edge.attr('line/stroke', edgeColor(latest.bpRatio))
        edge.attr('line/strokeWidth', edgeWidth(latest.queueFillRatio))
        edge.setData({ ...data, metrics: latest })
      })
    }

    const updateNodeStyles = () => {
      if (!graph) return
      const focusedSet =
        props.focusedPathVertexIds && props.focusedPathVertexIds.length > 0
          ? new Set(props.focusedPathVertexIds)
          : null
      const sharedSet = new Set(props.sharedVertexIds || [])
      const nodes = graph.getNodes()
      nodes.forEach((node) => {
        const data = (node.getData() || {}) as NodeStatus
        const latest = props.realtimeVertexStats?.[data.id]
        const nextBusy = Math.max(0, Math.min(1, busyRatioOf(data.vertexType, latest)))
        const nextDimmed = focusedSet ? !focusedSet.has(data.id) : false
        const nextBottleneck = !nextDimmed && props.bottleneckVertexId === data.id
        const nextShared = sharedSet.has(data.id)
        const lagBadge = props.sourceLagBadges?.[data.id]
        const nextLagText = lagBadge?.text
        const nextLagTone = lagBadge?.tone

        const changed =
          Math.abs((data.busyRatio ?? 0) - nextBusy) >= 1e-6 ||
          Boolean(data.dimmed) !== nextDimmed ||
          Boolean(data.bottleneck) !== nextBottleneck ||
          Boolean(data.shared) !== nextShared ||
          data.lagText !== nextLagText ||
          data.lagTone !== nextLagTone

        if (!changed) {
          setNodeBusyColorVar(node)
          return
        }
        node.setData({
          ...data,
          busyRatio: nextBusy,
          dimmed: nextDimmed,
          bottleneck: nextBottleneck,
          shared: nextShared,
          lagText: nextLagText,
          lagTone: nextLagTone
        })
        setNodeBusyColorVar(node)
      })
    }

    const fitGraph = (force?: boolean) => {
      if (!graph) return
      if (!force && userHasZoomed) return
      try {
        graph.zoomToFit({
          padding: { top: 16, right: 80, bottom: 16, left: 16 },
          maxScale: 1.6,
          minScale: 0.2
        })
        graph.centerContent()
      } catch {
        // ignore
      }
    }

    const zoomIn = () => {
      if (!graph) return
      userHasZoomed = true
      graph.zoom(0.1)
    }
    const zoomOut = () => {
      if (!graph) return
      userHasZoomed = true
      graph.zoom(-0.1)
    }
    const zoomReset = () => {
      if (!graph) return
      userHasZoomed = false
      graph.zoomTo(1)
      graph.centerContent()
    }

    watch(
      () => props.focusedId,
      () => {
        if (!graph || focusedId === props.focusedId) return
        if (props.focusedId) {
          // const cell = graph.getCellById('node-' + props.focusedId)
          // if (cell) {
          //   cell.trigger('click')
          // }
          graph.select('node-' + props.focusedId)
        } else {
          graph.select('node-0')
          // graph.trigger('blank:click')
        }
      }
    )
    watch(
      () => props.realtimeEdgeStats,
      () => updateEdgeStyles(),
      { deep: true }
    )
    watch(
      () => props.realtimeVertexStats,
      () => updateNodeStyles(),
      { deep: true }
    )
    watch(
      () => props.realtimeTick,
      () => {
        updateEdgeStyles()
        updateNodeStyles()
      }
    )
    watch(
      () => [
        props.focusedPathVertexIds,
        props.bottleneckVertexId,
        props.sharedVertexIds,
        props.sourceLagBadges
      ],
      () => {
        updateEdgeStyles()
        updateNodeStyles()
      },
      { deep: true }
    )
    onMounted(() => {
      graph = new Graph({
        container: graphContainerRef.value!,
        autoResize: true,
        panning: {
          enabled: true,
          eventTypes: ['leftMouseDown']
        },
        mousewheel: {
          enabled: true,
          // Allow zoom without holding Ctrl/⌘, since the graph is often larger than the viewport.
          // Users can still pan by dragging the canvas.
          modifiers: null,
          factor: 1.1,
          maxScale: 2,
          minScale: 0.2,
          zoomAtMousePosition: true
        },
        highlighting: {
          magnetAdsorbed: {
            name: 'stroke',
            args: {
              attrs: {
                fill: '#fff',
                stroke: '#31d0c6',
                strokeWidth: 4
              }
            }
          }
        },
        connecting: {
          snap: true,
          allowBlank: false,
          allowLoop: false,
          highlight: true,
          connector: 'algo-connector',
          connectionPoint: 'anchor',
          anchor: 'center',
          validateMagnet({ magnet }) {
            return magnet.getAttribute('port-group') !== 'left'
          },
          createEdge() {
            return graph.createEdge({
              shape: 'dag-edge',
              attrs: {
                line: {
                  strokeDasharray: '5 5'
                }
              },
              zIndex: -1
            })
          }
        }
      })
      graph.use(
        new Selection({
          multiple: false,
          rubberEdge: true,
          rubberNode: true,
          modifiers: 'shift',
          rubberband: true
        })
      )

      graph.on('edge:connected', ({ edge }) => {
        edge.attr({
          line: {
            strokeDasharray: ''
          }
        })
      })

      graph.on('scale', () => {
        userHasZoomed = true
      })

      graph.on('node:change:data', ({ node }) => {
        const edges = graph.getIncomingEdges(node)
        const { status } = node.getData() as NodeStatus
        edges?.forEach((edge) => {
          if (status === 'RUNNING') {
            edge.attr('line/strokeDasharray', 5)
            edge.attr('line/style/animation', 'running-line 30s infinite linear')
          } else {
            edge.attr('line/strokeDasharray', '')
            edge.attr('line/style/animation', '')
          }
        })
      })
      graph.on('node:click', ({ node }) => {
        const { id } = node.getData() as NodeStatus
        focusedId = id
        const vertex = props?.job?.jobDag?.vertexInfoMap?.find((item) => item.vertexId === id)
        props.onNodeClick(vertex)
      })
      graph.on('blank:click', () => {
        props.onNodeClick()
        props.onEdgeClick()
      })
      graph.on('edge:click', ({ edge }) => {
        const data = (edge.getData() || {}) as DagEdgeInfo
        props.onEdgeClick(data)
      })

      const init = () => {
        const matrix = [] as Vertex[][]
        const items: Cell.Metadata[] = []

        const offsetY = 72
        const offsetX = nodeWidth + 200

        const processed = [] as Vertex[]
        const vertexs = props?.job?.jobDag?.vertexInfoMap || []
        const edgeMap = props?.job?.jobDag?.pipelineEdges || {}
        let zIndex = 0
        for (const pipelineId of Object.keys(edgeMap)) {
          const edges = edgeMap[pipelineId]
          const row = [] as Vertex[]
          matrix.push(row)
          for (const edge of edges) {
            const edgeId = `edge-${pipelineId}-${edge.inputVertexId}-${edge.targetVertexId}`
            items.push({
              id: edgeId,
              shape: 'dag-edge',
              source: {
                cell: `node-${edge.inputVertexId}`,
                port: `node-${edge.inputVertexId}-right`
              },
              target: {
                cell: `node-${edge.targetVertexId}`,
                port: `node-${edge.targetVertexId}-left`
              },
              data: {
                edgeId,
                pipelineId,
                inputVertexId: Number(edge.inputVertexId),
                targetVertexId: Number(edge.targetVertexId)
              } as DagEdgeInfo,
              zIndex: zIndex++
            })
            const input = vertexs.find((item) => item.vertexId === Number(edge.inputVertexId))
            if (input && !processed.includes(input)) {
              row.push(input)
              processed.push(input)
            }
            const target = vertexs.find((item) => item.vertexId === Number(edge.targetVertexId))
            if (target && !processed.includes(target)) {
              row.push(target)
              processed.push(target)
            }
          }
        }
        matrix.forEach((row) => {
          row.sort((a, b) => {
            if (a.type === 'source') {
              return -1
            } else if (b.type === 'sink') {
              return 1
            } else {
              return 0
            }
          })
        })
        type Port = { id: string; group: string }
        matrix.forEach((row, rowNumber) => {
          row.forEach((item, colNumber) => {
            const data: NodeStatus = {
              id: item.vertexId,
              label: item.vertexName,
              status: props?.job?.jobStatus,
              vertexType: item.type,
              busyRatio: 0
            }
            const id = 'node-' + item.vertexId
            const ports = [] as Port[]
            if (colNumber !== 0) {
              ports.push({
                id: `${id}-left`,
                group: 'left'
              })
            }
            if (colNumber !== row.length - 1) {
              ports.push({
                id: `${id}-right`,
                group: 'right'
              })
            }
            items.push({
              id,
              shape: 'dag-node',
              x: colNumber * offsetX,
              y: rowNumber * offsetY,
              data,
              ports
            })
          })
        })

        const cells: Cell[] = []
        items.forEach((item) => {
          if (item.shape === 'dag-node') {
            cells.push(graph.createNode(item))
          } else {
            cells.push(graph.createEdge(item))
          }
        })
        graph.resetCells(cells)
        updateEdgeStyles()
        updateNodeStyles()
      }

      // 显示节点状态
      const showNodeStatus = async (statusList: NodeStatus[][]) => {
        const status = statusList[Math.floor(Math.random() * statusList.length)]
        status?.forEach((item) => {
          const { id, status } = item
          const node = graph.getCellById(`node-${id}`)
          const data = node.getData() as NodeStatus
          node.setData({
            ...data,
            status
          })
        })
        if (!status) return
        setTimeout(() => {
          showNodeStatus(statusList)
        }, 5000)
      }

      setTimeout(() => {
        init()
        fitGraph(true)
        clearInterval(styleTimer)
        styleTimer = window.setInterval(() => {
          updateEdgeStyles()
          updateNodeStyles()
        }, 2000)
      }, 500)

      if (graphContainerRef.value) {
        resizeObserver = new ResizeObserver(() => {
          fitGraph(false)
        })
        resizeObserver.observe(graphContainerRef.value)
      }
    })
    onUnmounted(() => {
      clearInterval(styleTimer)
      resizeObserver?.disconnect()
    })

    return () => (
      <div class="dag-wrapper">
        <div class="dag-toolbar">
          <button class="dag-btn" type="button" title="Zoom out" onClick={zoomOut}>
            −
          </button>
          <button class="dag-btn" type="button" title="Zoom in" onClick={zoomIn}>
            +
          </button>
          <button class="dag-btn" type="button" title="Fit" onClick={() => fitGraph(true)}>
            Fit
          </button>
          <button class="dag-btn" type="button" title="Reset" onClick={zoomReset}>
            1:1
          </button>
        </div>
        <div ref={graphContainerRef} class="dag-container" />
      </div>
    )
  }
})
