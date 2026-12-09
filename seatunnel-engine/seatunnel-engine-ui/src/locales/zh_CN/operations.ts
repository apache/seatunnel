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

export default {
  diagnostics: '诊断工具',
  snapshot: {
    title: '即时指标',
    refresh: '刷新指标',
    lastRefresh: '最近刷新：{time}',
    partial: '未能获取：{sources}',
    cluster: '作业数',
    resources: '工作节点资源',
    nodes: '节点指标',
    reporting: '上报节点数 / 节点总数',
    master: '当前主节点',
    running: '运行中作业',
    pending: '等待中作业',
    fixedSlots: '固定槽位已用 / 总量',
    dynamicSlots: '已用动态槽位',
    maxHeap: '已上报的最高堆内存使用率',
    maxPending: '单节点最大待处理调用数',
    address: '节点',
    status: '采集状态',
    reported: '已上报',
    timeout: '超时',
    unavailable: '不可用',
    heap: '堆内存已用 / 上限',
    cpu: '进程 CPU',
    slots: '槽位',
    dynamic: '已用 {count}（动态）',
    pendingCalls: '待处理调用',
    operationQueue: 'Hazelcast 操作队列',
    threads: 'JVM 线程'
  },
  optionRules: {
    title: 'Connector OptionRule',
    pluginType: '插件类型',
    pluginName: '插件名称',
    pluginNamePlaceholder: 'FakeSource、Console、Filter 等',
    load: '加载',
    pluginRequired: '插件名称不能为空。',
    loadFailed: '加载 Connector OptionRule 失败。',
    required: '必填',
    optional: '可选',
    root: '根规则',
    conditional: '条件规则',
    conditionRules: '条件规则',
    valueConstraints: '取值约束',
    section: '分组',
    ruleType: '规则类型',
    expression: '表达式',
    expressionTree: '表达式树',
    requiredCount: '必填项数量',
    optionalCount: '可选项数量',
    conditionCount: '嵌套条件数量',
    condition: '条件',
    key: '配置项',
    type: '类型',
    defaultValue: '默认值',
    fallbackKeys: '回退键',
    optionValues: '允许值',
    description: '说明'
  },
  httpStatus: {
    title: 'HTTP 服务状态',
    refresh: '刷新',
    loadFailed: '加载 HTTP 服务状态失败。',
    enabled: '已开启',
    disabled: '未开启',
    http: 'HTTP',
    https: 'HTTPS',
    httpPort: 'HTTP 端口',
    httpsPort: 'HTTPS 端口',
    contextPath: 'Context Path',
    dynamicPort: '动态端口',
    basicAuth: 'Basic Auth',
    mutualTls: '双向 TLS'
  }
}
