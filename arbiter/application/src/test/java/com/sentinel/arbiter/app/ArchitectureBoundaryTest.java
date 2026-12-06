package com.sentinel.arbiter.app;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.Test;

class ArchitectureBoundaryTest {

  private final com.tngtech.archunit.core.domain.JavaClasses classes =
      new ClassFileImporter()
          .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
          .importPackages("com.sentinel.arbiter");

  @Test
  void domainModulesDoNotBypassPortsToImportOtherDomainModules() {
    noClasses()
        .that()
        .resideInAPackage("com.sentinel.arbiter.policyengine..")
        .should()
        .dependOnClassesThat()
        .resideInAnyPackage(
            "com.sentinel.arbiter.leasemanager..",
            "com.sentinel.arbiter.forecastservice..",
            "com.sentinel.arbiter.rbacabac..",
            "com.sentinel.arbiter.app..")
        .check(classes);

    noClasses()
        .that()
        .resideInAPackage("com.sentinel.arbiter.leasemanager..")
        .should()
        .dependOnClassesThat()
        .resideInAnyPackage(
            "com.sentinel.arbiter.policyengine..",
            "com.sentinel.arbiter.forecastservice..",
            "com.sentinel.arbiter.rbacabac..",
            "com.sentinel.arbiter.app..")
        .check(classes);

    noClasses()
        .that()
        .resideInAPackage("com.sentinel.arbiter.forecastservice..")
        .should()
        .dependOnClassesThat()
        .resideInAnyPackage(
            "com.sentinel.arbiter.policyengine..",
            "com.sentinel.arbiter.leasemanager..",
            "com.sentinel.arbiter.rbacabac..",
            "com.sentinel.arbiter.app..")
        .check(classes);

    noClasses()
        .that()
        .resideInAPackage("com.sentinel.arbiter.rbacabac..")
        .should()
        .dependOnClassesThat()
        .resideInAnyPackage(
            "com.sentinel.arbiter.policyengine..",
            "com.sentinel.arbiter.leasemanager..",
            "com.sentinel.arbiter.forecastservice..",
            "com.sentinel.arbiter.app..")
        .check(classes);
  }
}
