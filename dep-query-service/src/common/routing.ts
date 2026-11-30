import type { AgentConfig, RouteRule } from './types';

/**
 * 最长前缀匹配：在路由规则中选出 prefix 长度最大且 key 以其开头的规则。
 * 空字符串前缀作为默认路由，可匹配任意键。
 */
export function matchRoute(config: AgentConfig, key: string): RouteRule | null {
  let best: RouteRule | null = null;
  for (const rule of config.routes) {
    if (key.startsWith(rule.prefix)) {
      if (best === null || rule.prefix.length > best.prefix.length) best = rule;
    }
  }
  return best;
}
