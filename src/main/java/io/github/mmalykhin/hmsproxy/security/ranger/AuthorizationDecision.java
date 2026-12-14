package io.github.mmalykhin.hmsproxy.security.ranger;

public record AuthorizationDecision(boolean allowed, Long policyId, boolean evaluated) {
  public static AuthorizationDecision notEvaluatedAllow() {
    return new AuthorizationDecision(true, null, false);
  }

  public static AuthorizationDecision allow() {
    return new AuthorizationDecision(true, null, true);
  }

  public static AuthorizationDecision allow(long policyId) {
    return new AuthorizationDecision(true, normalizePolicyId(policyId), true);
  }

  public static AuthorizationDecision deny() {
    return new AuthorizationDecision(false, null, true);
  }

  public static AuthorizationDecision deny(long policyId) {
    return new AuthorizationDecision(false, normalizePolicyId(policyId), true);
  }

  private static Long normalizePolicyId(long policyId) {
    return policyId > 0L ? policyId : null;
  }
}
