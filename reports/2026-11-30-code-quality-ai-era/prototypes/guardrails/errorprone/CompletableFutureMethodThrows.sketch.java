// SKETCH ONLY - not compiled. Shape of a custom Error Prone check for a `pulsar-errorprone-checks` module
// (loaded from the annotationProcessor path via ServiceLoader, see https://errorprone.info/docs/plugins).
// Typed version of prototypes/guardrails/ast-grep/cf-method-sync-throw.yml: it also catches subtypes and
// methods whose return type is declared through a type alias/generic, and it ignores lambdas precisely.
@AutoService(BugChecker.class)
@BugPattern(
    name = "CompletableFutureMethodThrows",
    severity = BugPattern.SeverityLevel.ERROR,
    summary = "A method returning CompletableFuture must not throw synchronously; callers chaining "
        + ".exceptionally()/.handle() never see it. Return CompletableFuture.failedFuture(e) or wrap the "
        + "body in FutureUtil.supplySafely(...). Converting is not mechanical when a caller relies on the "
        + "throw happening before async work starts: check call sites. See CODING.md#asynchronous-programming")
public final class CompletableFutureMethodThrows extends BugChecker implements BugChecker.MethodTreeMatcher {
    private static final Matcher<MethodTree> RETURNS_STAGE =
        Matchers.methodReturns(Matchers.isSubtypeOf("java.util.concurrent.CompletionStage"));

    @Override
    public Description matchMethod(MethodTree tree, VisitorState state) {
        if (tree.getBody() == null || !RETURNS_STAGE.matches(tree, state)) {
            return Description.NO_MATCH;
        }
        new TreeScanner<Void, Void>() {
            @Override public Void visitLambdaExpression(LambdaExpressionTree t, Void v) { return null; }  // stage bodies may throw
            @Override public Void visitClass(ClassTree t, Void v) { return null; }                       // anonymous/local classes
            @Override public Void visitThrow(ThrowTree t, Void v) {
                state.reportMatch(buildDescription(t)
                    // suggested fix only when the throw is a direct child of the method body or an `if`
                    .addFix(SuggestedFix.replace(t,
                        "return CompletableFuture.failedFuture(" + state.getSourceForNode(t.getExpression()) + ");"))
                    .build());
                return null;
            }
        }.scan(tree.getBody(), null);
        return Description.NO_MATCH;
    }
}
// Sibling checks worth writing in the same module (each ~50-100 lines + BugCheckerRefactoringTestHelper tests):
//   ThenApplyReturnsFuture      - thenApply/thenAccept/thenRun/whenComplete lambda whose body expression has
//                                 type CompletionStage (nested or dropped future) -> suggest thenCompose
//   CompleteUnderLock           - complete()/completeExceptionally()/callback invocation lexically inside
//                                 synchronized or between lock()/unlock()
//   BlockingCallInAsyncMethod   - join()/get()/Thread.sleep in a method returning CompletionStage or annotated
//                                 @EventLoopOnly; join() on a future proven complete (after allOf) is exempt
//   WrappedAsyncException       - completeExceptionally(new RuntimeException(t)) / instanceof on getCause()
//                                 without FutureUtil.unwrapCompletionException
