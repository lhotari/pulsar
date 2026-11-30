// SKETCH ONLY - not compiled. ArchUnit core API under TestNG (ClassFileImporter + rule.check), with
// FreezingArchRule as the ratchet (violation store committed under src/test/resources/archunit-store,
// freeze.store.default.allowStoreCreation=false in CI so nobody can create a fresh baseline there).
public class ArchitectureRulesTest {
    private static final JavaClasses CLIENT_API = new ClassFileImporter()
        .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
        .importPackages("org.apache.pulsar.client.api");

    @Test
    public void publicApiMustNotLeakThirdPartyTypes() {      // CODING.md#backward-compatibility
        noClasses().that().resideInAPackage("org.apache.pulsar.client.api..")
            .should().dependOnClassesThat().resideInAnyPackage(
                "io.netty..", "org.asynchttpclient..", "com.google.common..", "org.slf4j..")
            .because("shaded and unshaded clients differ; expose a Pulsar-owned abstraction instead")
            .check(CLIENT_API);                               // 0 violations today (import-level grep) -> not frozen
    }

    @Test
    public void noNewMockedPulsarServiceBaseTestSubclasses() {
        FreezingArchRule.freeze(
            noClasses().should().beAssignableTo("org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest")
                .because("new integration-style tests extend SharedPulsarBaseTest (CODING.md#testing-conventions)"))
            .check(brokerTestClasses());                      // 156 direct subclasses frozen today
    }

    @Test
    public void asyncMethodsAreNotSynchronized() {
        FreezingArchRule.freeze(
            noMethods().that().haveRawReturnType(CompletableFuture.class)
                .should().haveModifier(JavaModifier.SYNCHRONIZED)
                .because("the monitor is released when the method returns, not when the future completes; "
                    + "it does not protect the async continuation"))
            .check(brokerMainClasses());                      // 67 declarations in 32 files frozen today
    }
}
