// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaConstructor;
import com.tngtech.archunit.core.domain.JavaField;
import com.tngtech.archunit.core.domain.JavaMember;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.domain.JavaType;
import com.tngtech.archunit.core.domain.JavaTypeVariable;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

/**
 * ADR-0008: a type a caller can reach never exposes an implementation type. The designated public API
 * packages are checked; classes in them that no caller can reach, and everything outside them, are free to use
 * implementation types. A class that is itself in an internal package is implementation, however its package
 * is selected, and is not checked; what exposes it is.
 *
 * <p>"Exposes" means appearing in what a caller can compile against: a field type, a method's return,
 * parameter or thrown types, a constructor's parameters, a supertype, the bounds of a declared type parameter
 * (of the class, a method or a constructor), and any generic argument, wildcard bound or array component of
 * those. Inherited members count: a public class that extends a class with a public
 * method returning an internal type exposes it too.
 */
final class PublicApiBoundary {

    /**
     * Packages whose types are implementation, whatever module they are in (ADR-0008): anything named
     * {@code internal}, generated wire types, and the service implementations and runner internals of the
     * application. The list is the {@code internal} entries of {@code kestrel-dist/package-classification.txt}
     * (#114), handed in by the caller; nothing here keeps a copy.
     */
    private final String[] internal;

    /** What a caller-visible type may not expose: an implementation type for the first rule, an spi type for the second. */
    private final Predicate<JavaClass> forbidden;

    /** Whether a method or constructor marked {@code @Spi} is a declared gateway, and so is not checked (the level rule). */
    private final boolean gateways;

    private PublicApiBoundary(String[] internal) {
        this.internal = internal.clone();
        this.forbidden = type -> JavaClass.Predicates.resideInAnyPackage(this.internal).test(type);
        this.gateways = false;
    }

    private PublicApiBoundary(String[] internal, Predicate<JavaClass> forbidden) {
        this.internal = internal.clone();
        this.forbidden = forbidden;
        this.gateways = true;
    }

    /** The rule for the given designated public packages, with the given packages as implementation. */
    static ArchRule rule(String[] internalPackages, String... publicApiPackages) {
        return new PublicApiBoundary(internalPackages).build(publicApiPackages);
    }

    /** The rule as the repository designates it: the public and internal entries of the classification file. */
    static ArchRule rule(PackageClassification classification) {
        return rule(
                classification.patterns(PackageClassification.Kind.INTERNAL),
                classification.patterns(PackageClassification.Kind.PUBLIC));
    }

    /**
     * The API levels (consolidation design 4, #525 S9): a type at level consumer or authoring that a caller can reach never
     * exposes a type at level spi, in the same sense of "exposes" as the rule above. A type's level is that of its
     * {@code @Spi} or {@code @Consumer} marker, or of its enclosing type's, or else of its package in the classification.
     * A consumer exposing an authoring type is allowed (a consumer reads an outcome and passes a definition), and so is
     * an spi type that exposes anything.
     */
    static ArchRule levelRule(PackageClassification classification) {
        String[] internal = classification.patterns(PackageClassification.Kind.INTERNAL);
        PublicApiBoundary boundary = new PublicApiBoundary(internal, type -> levelOf(classification, type) == PackageClassification.Level.SPI);
        return classes()
                .that(new DescribedPredicate<JavaClass>("are consumer or authoring level") {
                    @Override
                    public boolean test(JavaClass type) {
                        PackageClassification.Level level = levelOf(classification, type);
                        return level == PackageClassification.Level.CONSUMER || level == PackageClassification.Level.AUTHORING;
                    }
                })
                .and(DescribedPredicate.not(JavaClass.Predicates.resideInAnyPackage(internal).as("are implementation")))
                .and(accessibleToCallers())
                .should(boundary.exposeNoForbiddenType("spi"))
                .because("consolidation design 4: consumer and authoring signatures never expose a type of the spi level");
    }

    /** The level of a type: its marker, else its enclosing type's, else its package's; null where it has none. */
    static PackageClassification.Level levelOf(PackageClassification classification, JavaClass type) {
        JavaClass owner = type.getBaseComponentType();
        for (JavaClass current = owner; ; current = current.getEnclosingClass().orElseThrow()) {
            if (current.isAnnotatedWith(SPI_MARKER)) {
                return PackageClassification.Level.SPI;
            }
            if (current.isAnnotatedWith(CONSUMER_MARKER)) {
                return PackageClassification.Level.CONSUMER;
            }
            if (current.getEnclosingClass().isEmpty()) {
                break;
            }
        }
        return classification.level(owner.getPackageName()).orElse(null);
    }

    static final String SPI_MARKER = "studio.goodlabs.kafka.kestrel.application.port.Spi";
    static final String CONSUMER_MARKER = "studio.goodlabs.kafka.kestrel.application.port.Consumer";

    private ArchRule build(String[] publicApiPackages) {
        return classes()
                .that(residesIn(publicApiPackages))
                .and(DescribedPredicate.not(JavaClass.Predicates.resideInAnyPackage(internal)
                        .as("are implementation")))
                .and(accessibleToCallers())
                .should(exposeNoForbiddenType("internal or wire"))
                .because("ADR-0008: public types never expose types of internal or wire packages");
    }

    private static DescribedPredicate<JavaClass> residesIn(String... packages) {
        return JavaClass.Predicates.resideInAnyPackage(packages).as("reside in the public API packages");
    }

    private static DescribedPredicate<JavaClass> accessibleToCallers() {
        return new DescribedPredicate<>("are accessible to callers") {
            @Override
            public boolean test(JavaClass type) {
                return accessible(type);
            }
        };
    }

    private static boolean accessible(JavaClass type) {
        boolean reachable = type.getModifiers().contains(JavaModifier.PUBLIC)
                || (type.getModifiers().contains(JavaModifier.PROTECTED) && type.getEnclosingClass().isPresent());
        return reachable && type.getEnclosingClass().map(PublicApiBoundary::accessible).orElse(true);
    }

    /** What a caller can use of a member: public, or protected on a class that can be extended. */
    private static boolean usable(JavaMember member, JavaClass through) {
        if (member.getModifiers().contains(JavaModifier.SYNTHETIC)) {
            return false;
        }
        return member.getModifiers().contains(JavaModifier.PUBLIC)
                || (member.getModifiers().contains(JavaModifier.PROTECTED)
                        && !through.getModifiers().contains(JavaModifier.FINAL));
    }

    private ArchCondition<JavaClass> exposeNoForbiddenType(String kind) {
        return new ArchCondition<>("expose no " + kind + " type") {
            @Override
            public void check(JavaClass type, ConditionEvents events) {
                for (String exposure : exposures(type)) {
                    events.add(SimpleConditionEvent.violated(type, exposure));
                }
            }
        };
    }

    private List<String> exposures(JavaClass type) {
        List<String> found = new ArrayList<>();
        type.getSuperclass().ifPresent(superclass -> collect(found, type.getName() + " extends", superclass));
        for (JavaType implemented : type.getInterfaces()) {
            collect(found, type.getName() + " implements", implemented);
        }
        collectBounds(found, type.getName(), type.getTypeParameters());
        for (JavaField field : type.getAllFields()) {
            if (usable(field, type)) {
                collect(found, label(type, field) + " has the type", field.getType());
            }
        }
        for (JavaConstructor constructor : type.getConstructors()) {
            if (usable(constructor, type) && !gateway(constructor)) {
                collectBounds(found, label(type, constructor), constructor.getTypeParameters());
                for (JavaType parameter : constructor.getParameterTypes()) {
                    collect(found, label(type, constructor) + " takes", parameter);
                }
            }
        }
        for (JavaMethod method : type.getAllMethods()) {
            if (usable(method, type) && !gateway(method)) {
                collectBounds(found, label(type, method), method.getTypeParameters());
                collect(found, label(type, method) + " returns", method.getReturnType());
                for (JavaType parameter : method.getParameterTypes()) {
                    collect(found, label(type, method) + " takes", parameter);
                }
                for (JavaClass thrown : method.getThrowsClause().getTypes()) {
                    collect(found, label(type, method) + " throws", thrown);
                }
            }
        }
        return found;
    }

    private boolean gateway(JavaMember member) {
        return gateways && member.isAnnotatedWith(SPI_MARKER);
    }

    private static String label(JavaClass through, JavaMember member) {
        String owner = member.getOwner().equals(through)
                ? through.getName()
                : through.getName() + " (inherited from " + member.getOwner().getName() + ")";
        return owner + "." + member.getName();
    }

    private void collectBounds(List<String> found, String owner, List<? extends JavaTypeVariable<?>> parameters) {
        for (JavaTypeVariable<?> parameter : parameters) {
            for (JavaType bound : parameter.getUpperBounds()) {
                collect(found, owner + " declares " + parameter.getName() + " bounded by", bound);
            }
        }
    }

    private void collect(List<String> found, String what, JavaType type) {
        Set<JavaClass> involved = new LinkedHashSet<>(type.getAllInvolvedRawTypes());
        for (JavaClass candidate : involved) {
            JavaClass base = candidate.getBaseComponentType();
            if (forbidden.test(base)) {
                found.add(what + " " + base.getName());
            }
        }
    }
}
