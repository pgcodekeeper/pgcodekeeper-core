/*******************************************************************************
 * Copyright 2017-2026 TAXTELECOM, LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *******************************************************************************/
package org.pgcodekeeper.core.database.ms.schema;

import org.pgcodekeeper.core.database.api.schema.*;
import org.pgcodekeeper.core.hasher.Hasher;
import org.pgcodekeeper.core.script.SQLScript;

import java.util.Collection;
import java.util.Collections;

/**
 * Abstract base class for Microsoft SQL table constraints.
 * Provides common functionality for constraint management including disabled state handling.
 */
public abstract class MsConstraint extends MsAbstractStatement implements IConstraint {

    private boolean isNotValid;
    private boolean isDisabled;

    /**
     * Creates a new Microsoft SQL constraint with the specified name.
     *
     * @param name the constraint name
     */
    protected MsConstraint(String name) {
        super(name);
    }

    @Override
    public void getCreationSQL(SQLScript script) {
        final StringBuilder sbSQL = new StringBuilder();
        appendAlterTable(sbSQL);
        if (isNotValid) {
            sbSQL.append(" WITH NOCHECK");
        }
        sbSQL.append("\n\tADD ");
        if (!name.isEmpty()) {
            sbSQL.append("CONSTRAINT ").append(getQuotedName()).append(' ');
        }
        sbSQL.append(getDefinition());
        script.addStatement(sbSQL);

        // 1) if is not valid, after adding it is disabled by default
        // 2) can't be valid if disabled
        if (isNotValid) {
            StringBuilder sb = new StringBuilder();
            appendAlterTable(sb);
            sb.append(' ');
            if (isDisabled) {
                sb.append("NO");
            }
            sb.append("CHECK CONSTRAINT ").append(getQuotedName());
            script.addStatement(sb);
        }
    }

    @Override
    public ObjectState appendAlterSQL(IStatement newCondition, SQLScript script) {
        int startSize = script.getSize();
        MsConstraint newConstr = (MsConstraint) newCondition;

        if (!compareUnalterable(newConstr)) {
            return ObjectState.RECREATE;
        }

        if (isNotValid != newConstr.isNotValid || isDisabled != newConstr.isDisabled) {
            StringBuilder sb = new StringBuilder();
            appendAlterTable(sb);
            sb.append(" WITH ");
            if (newConstr.isNotValid) {
                sb.append("NO");
            }
            sb.append("CHECK ");
            if (newConstr.isDisabled) {
                sb.append("NO");
            }
            sb.append("CHECK CONSTRAINT ").append(newConstr.getQuotedName());
            script.addStatement(sb);
        }

        return getObjectState(script, startSize);
    }

    @Override
    public void getDropSQL(SQLScript script, boolean optionExists) {
        final StringBuilder sbSQL = new StringBuilder();
        appendAlterTable(sbSQL);
        sbSQL.append("\n\tDROP CONSTRAINT ");
        if (optionExists) {
            sbSQL.append(IF_EXISTS);
        }
        sbSQL.append(getQuotedName());
        script.addStatement(sbSQL);
    }

    private void appendAlterTable(StringBuilder sb) {
        sb.append("ALTER ").append(parent.getStatementType().name()).append(' ');
        sb.append(getParent().getQualifiedName());
    }

    @Override
    public ObjectLocation getLocation() {
        ObjectLocation location = meta.getLocation();
        if (location == null) {
            location = parent.getLocation();
        }
        return location;
    }

    protected abstract boolean compareUnalterable(MsConstraint newConstr);

    protected abstract MsConstraint getConstraintCopy();

    public void setDisabled(boolean isDisabled) {
        this.isDisabled = isDisabled;
        resetHash();
    }

    public void setNotValid(boolean isNotValid) {
        this.isNotValid = isNotValid;
        resetHash();
    }

    @Override
    public Collection<String> getColumns() {
        return Collections.emptySet();
    }

    @Override
    public boolean containsColumn(String name) {
        return getColumns().contains(name);
    }

    @Override
    public String getTableName() {
        return parent.getName();
    }

    @Override
    public void computeHash(Hasher hasher) {
        hasher.put(isDisabled);
        hasher.put(isNotValid);
    }

    @Override
    public boolean compare(IStatement obj) {
        return obj instanceof MsConstraint con
                && super.compare(obj)
                && isDisabled == con.isDisabled
                && isNotValid == con.isNotValid;
    }

    @Override
    protected MsConstraint getCopy() {
        MsConstraint constraintDst = getConstraintCopy();
        constraintDst.setDisabled(isDisabled);
        constraintDst.setNotValid(isNotValid);
        return constraintDst;
    }
}
