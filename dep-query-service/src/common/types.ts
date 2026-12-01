/** 共享类型定义 */

export interface MirrorEndpoint {
  base: string;
}

export interface RouteRule {
  /** 前缀，空字符串表示默认路由 */
  prefix: string;
  mirror: string;
}

/** 代理配置：版本 + 有序路由规则 + 镜像地址表 */
export interface AgentConfig {
  version: string;
  routes: RouteRule[];
  mirrors: Record<string, MirrorEndpoint>;
}

export interface CacheGetRequest {
  mirror: string;
  key: string;
  /** 镜像访问地址，由代理从自己的配置中取出后带给缓存端 */
  base: string;
}

/** 流式取数请求体与普通取数同构，复用复合键与回源地址 */
export type CacheStreamRequest = CacheGetRequest;

export interface CacheGetResponse {
  mirror: string;
  key: string;
  content: string;
  /** cache=缓存命中；upstream=本次回源；coalesced=搭车并发冷读 */
  source: 'cache' | 'upstream' | 'coalesced';
}

export interface AgentReadResponse {
  nodeId: string;
  key: string;
  mirror: string;
  version: string;
  fence: number;
  content: string;
}

export interface EffectiveResponse {
  nodeId: string;
  fence: number;
  version: string;
  routes: RouteRule[];
}
